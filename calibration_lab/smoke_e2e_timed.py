#!/usr/bin/env python3 -I
"""timed 模式端到端冒烟：真实 worker 全自动完成校准（无需手动 finish）。

启动队列 + timed 模拟器 + 一个 worker，提交两条请求，轮询直到 SUCCEEDED。
"""
import os
import signal
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import request_json, wait_until  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
tmp = tempfile.mkdtemp(prefix="e2e-smoke-")


def free_port():
    import socket
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


qp, sp = free_port(), free_port()
queue_url = f"http://127.0.0.1:{qp}"
sim_url = f"http://127.0.0.1:{sp}"
procs = []


def start(script, *args):
    log = open(os.path.join(tmp, script + ".log"), "w")
    p = subprocess.Popen(
        [sys.executable, "-I", script, *args], cwd=HERE,
        stdout=log, stderr=subprocess.STDOUT,
    )
    procs.append(p)
    return p


def wait_health(url):
    wait_until(lambda: _ok(url), timeout=10, message=f"{url} 未就绪")


def _ok(url):
    try:
        request_json("GET", url + "/health", timeout=1)
        return True
    except OSError:
        return False


try:
    start("queue_service.py", "--port", str(qp),
          "--db", os.path.join(tmp, "q.db"),
          "--max-unfinished", "10", "--max-execution-slots", "2", "--lease-seconds", "5")
    start("simulator.py", "--port", str(sp),
          "--state-dir", os.path.join(tmp, "sim"),
          "--instruments", "E2E-A,E2E-B", "--mode", "timed", "--timed-duration", "1.2")
    start("worker.py", "--queue", queue_url, "--simulator", sim_url,
          "--worker-id", "smoke-worker", "--lease-seconds", "5")
    wait_health(queue_url)
    wait_health(sim_url)

    ids = []
    for inst in ("E2E-A", "E2E-B"):
        st, body = request_json("POST", queue_url + "/requests",
                                {"instrument_id": inst, "payload": {"smoke": True}})
        assert st == 201, body
        ids.append(body["request"]["id"])
    print(f"已提交 {len(ids)} 条请求: {ids}")

    for rid in ids:
        row = wait_until(
            lambda rid=rid: (lambda r: r if r and r["state"] == "SUCCEEDED" else None)(
                (request_json("GET", f"{queue_url}/requests/{rid}")[1])["request"]),
            timeout=20, message=f"{rid} 未成功",
        )
        print(f"  {rid} -> {row['state']} result={row['result']}")

    st, body = request_json("GET", queue_url + "/snapshot")
    assert body["counts"].get("RUNNING", 0) == 0 and body["counts"].get("QUEUED", 0) == 0, body
    print(f"\nE2E SMOKE PASS（{tmp}）")
finally:
    for p in reversed(procs):
        if p.poll() is None:
            p.send_signal(signal.SIGTERM)
    for p in procs:
        try:
            p.wait(timeout=5)
        except subprocess.TimeoutExpired:
            p.kill()

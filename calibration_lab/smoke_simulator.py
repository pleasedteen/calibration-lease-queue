#!/usr/bin/env python3 -I
"""timed 模式模拟器冒烟：自动结束、状态查询、重启持久化。"""
import json
import os
import signal
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import request_json  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
tmp = tempfile.mkdtemp(prefix="sim-smoke-")
state = os.path.join(tmp, "sim")
port = "18123"
base = f"http://127.0.0.1:{port}"


def start_sim():
    log = open(os.path.join(tmp, "sim.log"), "a")
    return subprocess.Popen(
        [sys.executable, "-I", "simulator.py", "--port", port,
         "--state-dir", state, "--instruments", "SMOKE-1",
         "--mode", "timed", "--timed-duration", "1.2"],
        cwd=HERE, stdout=log, stderr=subprocess.STDOUT,
    )


def wait_up():
    deadline = time.time() + 8
    while time.time() < deadline:
        try:
            request_json("GET", base + "/health", timeout=1)
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError("simulator did not start")


failures = []

p = start_sim()
wait_up()
print("1) 启动 timed 模拟器，自动生成 attempt 启动校准")
st, body = request_json(
    "POST", base + "/instruments/SMOKE-1/calibrations",
    {"request_id": "REQ-SMOKE"}, raise_on_error=False,
)
assert st == 201, (st, body)
attempt = body["calibration"]["attempt_id"]
print(f"   start -> 201 attempt={attempt} (无 timer 泄漏: {'timer' not in body['calibration']})")
assert "timer" not in body["calibration"]

st, body = request_json("GET", base + "/instruments/SMOKE-1")
assert st == 200 and body["state"] == "busy", body
print(f"2) 忙状态查询正常: state=busy current={body['current_attempt']['attempt_id']}")

time.sleep(1.6)
st, body = request_json(
    "GET", f"{base}/instruments/SMOKE-1/result?attempt_id={attempt}")
assert st == 200 and body["success"] is True, body
print(f"3) 定时自动结束并产生回执: success={body['success']} note={body['result']['note']!r}")

p.send_signal(signal.SIGTERM)
p.wait(timeout=5)

p2 = start_sim()
wait_up()
st, body = request_json(
    "GET", f"{base}/instruments/SMOKE-1/result?attempt_id={attempt}")
assert st == 200 and body["success"] is True, body
print("4) 模拟器重启后历史回执仍可查询（本地文件持久化）")
p2.send_signal(signal.SIGTERM)
p2.wait(timeout=5)

# 5) 校准进行中重启模拟器：运行中的校准继续占用仪器，重启后按剩余时间自动结束
p3 = start_sim()
wait_up()
st, body = request_json(
    "POST", base + "/instruments/SMOKE-1/calibrations",
    {"request_id": "REQ-RUNNING-RESTART"}, raise_on_error=False,
)
assert st == 201, (st, body)
attempt2 = body["calibration"]["attempt_id"]
time.sleep(0.4)  # 让定时器跑起来后强杀
p3.kill()
p3.wait(timeout=5)
p4 = start_sim()
wait_up()
st, body = request_json("GET", base + "/instruments/SMOKE-1")
assert st == 200 and body["state"] == "busy" \
    and body["current_attempt"]["attempt_id"] == attempt2, body
print(f"5) 校准进行中重启模拟器：仪器仍被同一 attempt {attempt2} 占用")
# 重启后定时器按剩余时间重新计时（1.2s 校准已跑约 0.4s，剩余约 0.8s）
deadline = time.time() + 5
while time.time() < deadline:
    st, body = request_json(
        "GET", f"{base}/instruments/SMOKE-1/result?attempt_id={attempt2}",
        raise_on_error=False,
    )
    if st == 200:
        break
    assert st == 404, (st, body)
    time.sleep(0.1)
else:
    raise AssertionError("重启后校准未自动结束")
assert body["success"] is True, body
print("   重启后定时器按剩余时间自动结束，回执可查")
p4.send_signal(signal.SIGTERM)
p4.wait(timeout=5)
print(f"\nSMOKE PASS（状态目录 {state}）")

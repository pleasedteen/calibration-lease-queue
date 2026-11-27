"""校准队列 HTTP 服务。

职责与关键语义
--------------
1. 测试台通过 ``POST /requests`` 提交校准请求，每条请求指定一台仪器；
   未完成请求（QUEUED/RUNNING）数量受 ``--max-unfinished`` 限制，
   满了返回 HTTP 503 与明确的重试提示。
2. 工作进程通过 ``POST /requests/claim`` 原子领取任务：

   * 同一台仪器同一时刻最多一项 RUNNING 校准（仪器互斥）；
   * 全局同时运行的校准数受 ``--max-execution-slots`` 限制；
   * 领取候选按 FIFO 排序，但忙碌仪器的积压不会挡住空闲仪器开工——
     只要存在“仪器空闲且执行位有空”的候选就立刻返回，即使它排在队尾；
   * 执行位占满时，优先让租约过期的 RUNNING 请求被同机重领（不新增运行数）。
3. 租约（lease）：领取时带 ``lease_seconds``，工作进程用
   ``POST /requests/{id}/renew`` 续约；只要持续续约，慢校准可以一直跑到完成。
4. 租约过期后请求不会丢：仪器空闲时其他工作进程可重新领取，拿到新的
   ``attempt_id``。旧 attempt 的续约/回执一律 409 拒绝，请求状态与结果不变。
5. 完成回执 ``POST /requests/{id}/complete`` 必须携带匹配的 ``attempt_id``
   且租约仍有效，否则拒绝（迟到回执保护）。
6. 全部状态写入 SQLite（WAL 模式）。服务被强制杀掉重启后：

   * SUCCEEDED/FAILED 的结果仍可查询；
   * QUEUED 请求继续可领取；
   * RUNNING 请求仍是 RUNNING，继续占用仪器与执行位，
     等其租约过期且仪器空闲后可被重新执行。

启动示例::

    python -I queue_service.py --port 8080 --db ./data/queue/queue.db \
        --max-unfinished 100 --max-execution-slots 2 --lease-seconds 15
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional, Tuple

SCHEMA = """
CREATE TABLE IF NOT EXISTS requests (
    id              TEXT PRIMARY KEY,
    instrument_id   TEXT NOT NULL,
    payload         TEXT NOT NULL,
    state           TEXT NOT NULL CHECK (state IN ('QUEUED','RUNNING','SUCCEEDED','FAILED')),
    created_at      REAL NOT NULL,
    updated_at      REAL NOT NULL,
    claimed_by      TEXT,
    attempt_id      TEXT,
    lease_expires_at REAL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    result          TEXT,
    error           TEXT,
    last_event      TEXT NOT NULL DEFAULT 'created'
);
CREATE INDEX IF NOT EXISTS idx_requests_state_created
    ON requests(state, created_at);
CREATE INDEX IF NOT EXISTS idx_requests_instrument_state
    ON requests(instrument_id, state);
"""

# 未完成（仍占用提交配额）的状态
UNFINISHED_STATES = ("QUEUED", "RUNNING")
TERMINAL_STATES = ("SUCCEEDED", "FAILED")


class QueueStore:
    """SQLite 封装。每个 HTTP 请求使用独立短连接，配合 WAL 支持多线程并发。"""

    def __init__(self, db_path: str):
        self.db_path = db_path
        os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        # 初始化 + 持久化 PRAGMA
        conn = self._connect()
        try:
            conn.executescript(SCHEMA)
            conn.commit()
        finally:
            conn.close()
        # 串行化所有写事务，保证“检查-领取-落库”的原子性；
        # 读请求（查询状态）不受这把锁限制。
        self.write_lock = threading.RLock()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path,
            timeout=30.0,
            isolation_level=None,  # 显式事务
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=30000;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    # ---------------- 提交 ----------------
    def count_unfinished(self) -> int:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT COUNT(*) AS c FROM requests WHERE state IN (?, ?)",
                UNFINISHED_STATES,
            ).fetchone()
            return int(row["c"])
        finally:
            conn.close()

    def create_request(
        self,
        instrument_id: str,
        payload: Dict[str, Any],
        max_unfinished: int,
    ) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
        """返回 (request, rejection)，二者其一为 None。"""
        now = time.time()
        request_id = f"REQ-{uuid.uuid4().hex[:12]}"
        with self.write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                count = conn.execute(
                    "SELECT COUNT(*) AS c FROM requests WHERE state IN (?, ?)",
                    UNFINISHED_STATES,
                ).fetchone()["c"]
                if count >= max_unfinished:
                    conn.execute("COMMIT;")
                    return None, {
                        "error": "queue capacity reached",
                        "limit": max_unfinished,
                        "unfinished": count,
                        "retryable": True,
                        "retry_after_seconds": 2,
                        "hint": "未完成请求数已达上限，请稍后重试提交。",
                    }
                conn.execute(
                    """
                    INSERT INTO requests (id, instrument_id, payload, state, created_at,
                                          updated_at, last_event)
                    VALUES (?, ?, ?, 'QUEUED', ?, ?, 'submitted')
                    """,
                    (
                        request_id,
                        instrument_id,
                        json.dumps(payload, ensure_ascii=False),
                        now,
                        now,
                    ),
                )
                conn.execute("COMMIT;")
                return self._get_row(conn, request_id), None
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    # ---------------- 领取 ----------------
    def claim(
        self,
        worker_id: str,
        lease_seconds: float,
        max_execution_slots: int,
        instruments: Optional[List[str]],
    ) -> Optional[Dict[str, Any]]:
        """原子地领取一项可执行请求，没有可领取项时返回 None。"""
        now = time.time()
        lease_expires = now + max(1.0, lease_seconds)
        with self.write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                running_count = conn.execute(
                    "SELECT COUNT(*) AS c FROM requests WHERE state='RUNNING'"
                ).fetchone()["c"]

                # 每台仪器当前 RUNNING（租约有效与否都算占用：校准仍在仪器上跑，
                # 只有等仪器空闲、重领成功后才会切换到新的尝试）。
                busy_instruments = {
                    row["instrument_id"]
                    for row in conn.execute(
                        "SELECT DISTINCT instrument_id FROM requests WHERE state='RUNNING'"
                    ).fetchall()
                }

                # 可重领的过期 RUNNING：仪器必然“忙”（它自己占着），
                # 重领不增加 running_count，所以不受执行位上限阻挡。
                reclaim_rows = conn.execute(
                    """
                    SELECT * FROM requests
                    WHERE state='RUNNING' AND lease_expires_at < ?
                    ORDER BY lease_expires_at ASC
                    """,
                    (now,),
                ).fetchall()

                # 可新开的 QUEUED：仪器当前没有 RUNNING 占用。
                queued_rows = conn.execute(
                    """
                    SELECT * FROM requests
                    WHERE state='QUEUED'
                    ORDER BY created_at ASC, id ASC
                    """
                ).fetchall()

                def allowed(row) -> bool:
                    if instruments is not None and row["instrument_id"] not in instruments:
                        return False
                    return True

                candidate: Optional[sqlite3.Row] = None
                reclaim = False

                # 1) 执行位有空：优先 FIFO 的 QUEUED 空闲仪器候选（不被队头阻塞），
                #    其次处理过期重领。
                if running_count < max_execution_slots:
                    for row in queued_rows:
                        if allowed(row) and row["instrument_id"] not in busy_instruments:
                            candidate = row
                            reclaim = False
                            break
                    if candidate is None:
                        for row in reclaim_rows:
                            if allowed(row):
                                candidate = row
                                reclaim = True
                                break
                else:
                    # 2) 执行位占满：只能重领过期 RUNNING（不新增运行数），
                    #    QUEUED 一律等待，避免突破执行位上限。
                    for row in reclaim_rows:
                        if allowed(row):
                            candidate = row
                            reclaim = True
                            break

                if candidate is None:
                    conn.execute("COMMIT;")
                    return None

                attempt_id = f"ATT-{uuid.uuid4().hex[:12]}"
                conn.execute(
                    """
                    UPDATE requests
                    SET state='RUNNING', claimed_by=?, attempt_id=?,
                        lease_expires_at=?, attempts=attempts+1, updated_at=?,
                        last_event=?
                    WHERE id=?
                    """,
                    (
                        worker_id,
                        attempt_id,
                        lease_expires,
                        now,
                        "reclaimed after expired lease" if reclaim else "claimed",
                        candidate["id"],
                    ),
                )
                conn.execute("COMMIT;")
                row = self._get_row(conn, candidate["id"])
                row["_claim_mode"] = "reclaim" if reclaim else "new"
                row["_running_count_after_claim"] = running_count if reclaim else running_count + 1
                return row
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    # ---------------- 续约 / 完成 ----------------
    def renew(self, request_id: str, attempt_id: str, lease_seconds: float) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        now = time.time()
        with self.write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                row = self._get_row(conn, request_id)
                if row is None:
                    conn.execute("COMMIT;")
                    return None, "request not found"
                if row["state"] != "RUNNING":
                    conn.execute("COMMIT;")
                    return None, f"request is {row['state']}, not RUNNING"
                if row["attempt_id"] != attempt_id:
                    conn.execute("COMMIT;")
                    return None, "attempt_id stale or unknown (late renew rejected)"
                if row["lease_expires_at"] < now:
                    conn.execute("COMMIT;")
                    return None, "lease already expired; claim must be retried"
                new_expiry = now + max(1.0, lease_seconds)
                conn.execute(
                    "UPDATE requests SET lease_expires_at=?, updated_at=?, last_event='renewed' WHERE id=?",
                    (new_expiry, now, request_id),
                )
                conn.execute("COMMIT;")
                return self._get_row(conn, request_id), None
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    def complete(
        self,
        request_id: str,
        attempt_id: str,
        success: bool,
        result: Optional[Dict[str, Any]],
        error: Optional[str],
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        """完成回执。任何不匹配都拒绝且不改变状态/结果。"""
        now = time.time()
        with self.write_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                row = self._get_row(conn, request_id)
                if row is None:
                    conn.execute("COMMIT;")
                    return None, "request not found"
                if row["state"] in TERMINAL_STATES:
                    conn.execute("COMMIT;")
                    return None, f"request already {row['state']}; late receipt rejected"
                if row["state"] != "RUNNING":
                    conn.execute("COMMIT;")
                    return None, f"request is {row['state']}; receipt rejected"
                if row["attempt_id"] != attempt_id:
                    conn.execute("COMMIT;")
                    return None, "attempt_id stale or unknown (late receipt rejected)"
                if row["lease_expires_at"] < now:
                    conn.execute("COMMIT;")
                    return None, "lease expired before receipt; late receipt rejected"
                new_state = "SUCCEEDED" if success else "FAILED"
                conn.execute(
                    """
                    UPDATE requests
                    SET state=?, result=?, error=?, updated_at=?, last_event='completed'
                    WHERE id=?
                    """,
                    (
                        new_state,
                        json.dumps(result, ensure_ascii=False) if result is not None else None,
                        error if not success else None,
                        now,
                        request_id,
                    ),
                )
                conn.execute("COMMIT;")
                return self._get_row(conn, request_id), None
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    # ---------------- 查询 ----------------
    def get(self, request_id: str) -> Optional[Dict[str, Any]]:
        conn = self._connect()
        try:
            return self._get_row(conn, request_id)
        finally:
            conn.close()

    def list_requests(self, state: Optional[str]) -> List[Dict[str, Any]]:
        conn = self._connect()
        try:
            if state:
                rows = conn.execute(
                    "SELECT * FROM requests WHERE state=? ORDER BY created_at ASC", (state,)
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM requests ORDER BY created_at ASC").fetchall()
            return [self._row_to_dict(r) for r in rows]
        finally:
            conn.close()

    def snapshot(self) -> Dict[str, Any]:
        conn = self._connect()
        try:
            counts = {
                r["state"]: r["c"]
                for r in conn.execute(
                    "SELECT state, COUNT(*) AS c FROM requests GROUP BY state"
                ).fetchall()
            }
            running = [
                self._row_to_dict(r)
                for r in conn.execute(
                    "SELECT * FROM requests WHERE state='RUNNING' ORDER BY updated_at ASC"
                ).fetchall()
            ]
            return {"counts": counts, "running": running, "now": time.time()}
        finally:
            conn.close()

    # ---------------- 行映射 ----------------
    def _get_row(self, conn: sqlite3.Connection, request_id: str) -> Optional[Dict[str, Any]]:
        row = conn.execute("SELECT * FROM requests WHERE id=?", (request_id,)).fetchone()
        return self._row_to_dict(row) if row else None

    @staticmethod
    def _row_to_dict(row: sqlite3.Row) -> Dict[str, Any]:
        d = dict(row)
        d["payload"] = json.loads(d["payload"]) if d.get("payload") else None
        d["result"] = json.loads(d["result"]) if d.get("result") else None
        d["lease_active"] = (
            d["state"] == "RUNNING"
            and d["lease_expires_at"] is not None
            and d["lease_expires_at"] >= time.time()
        )
        return d


def make_handler(store: QueueStore, cfg: "Config"):
    class Handler(BaseHTTPRequestHandler):
        server_version = "CalibQueue/1.0"

        def log_message(self, fmt, *args):
            if os.environ.get("QUEUE_HTTP_LOG"):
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

        def do_GET(self):  # noqa: N802
            try:
                path = self.path.split("?", 1)[0]
                parts = [p for p in path.split("/") if p]
                if path == "/health":
                    self._send(200, {"status": "ok", "time": time.time()})
                    return
                if path == "/requests":
                    state = self._query().get("state")
                    if state and state not in ("QUEUED", "RUNNING", "SUCCEEDED", "FAILED"):
                        self._send(400, {"error": f"unknown state filter {state}"})
                        return
                    self._send(200, {"requests": store.list_requests(state)})
                    return
                if path == "/snapshot":
                    self._send(200, store.snapshot())
                    return
                if len(parts) == 2 and parts[0] == "requests":
                    row = store.get(parts[1])
                    if row is None:
                        self._send(404, {"error": "request not found", "request_id": parts[1]})
                    else:
                        self._send(200, {"request": row})
                    return
                self._send(404, {"error": "unknown path", "path": path})
            except Exception as exc:  # pragma: no cover
                self._send(500, {"error": f"internal error: {exc}"})

        def do_POST(self):  # noqa: N802
            try:
                path = self.path.split("?", 1)[0]
                parts = [p for p in path.split("/") if p]
                body = self._read_json()

                if path == "/requests":
                    instrument_id = body.get("instrument_id")
                    if not instrument_id or not isinstance(instrument_id, str):
                        self._send(400, {"error": "instrument_id is required"})
                        return
                    payload = body.get("payload", {})
                    if not isinstance(payload, dict):
                        self._send(400, {"error": "payload must be a JSON object"})
                        return
                    row, rejection = store.create_request(
                        instrument_id, payload, cfg.max_unfinished
                    )
                    if rejection is not None:
                        self._send(503, rejection)
                    else:
                        self._send(201, {"request": row})
                    return

                if path == "/requests/claim":
                    worker_id = body.get("worker_id") or f"worker-{uuid.uuid4().hex[:8]}"
                    lease_seconds = float(body.get("lease_seconds", cfg.lease_seconds))
                    instruments = body.get("instruments")
                    if instruments is not None and not isinstance(instruments, list):
                        self._send(400, {"error": "instruments must be a list or null"})
                        return
                    row = store.claim(
                        worker_id, lease_seconds, cfg.max_execution_slots, instruments
                    )
                    if row is None:
                        self._send(200, {"request": None, "reason": "no claimable work"})
                    else:
                        self._send(200, {"request": row})
                    return

                if len(parts) == 3 and parts[0] == "requests" and parts[2] == "renew":
                    attempt_id = body.get("attempt_id")
                    if not attempt_id:
                        self._send(400, {"error": "attempt_id is required"})
                        return
                    lease_seconds = float(body.get("lease_seconds", cfg.lease_seconds))
                    row, err = store.renew(parts[1], attempt_id, lease_seconds)
                    if err:
                        self._send(409, {"error": err, "request_id": parts[1]})
                    else:
                        self._send(200, {"request": row})
                    return

                if len(parts) == 3 and parts[0] == "requests" and parts[2] == "complete":
                    attempt_id = body.get("attempt_id")
                    if not attempt_id:
                        self._send(400, {"error": "attempt_id is required"})
                        return
                    success = bool(body.get("success", True))
                    row, err = store.complete(
                        parts[1],
                        attempt_id,
                        success=success,
                        result=body.get("result"),
                        error=body.get("error"),
                    )
                    if err:
                        self._send(409, {"error": err, "request_id": parts[1]})
                    else:
                        self._send(200, {"request": row})
                    return

                self._send(404, {"error": "unknown path", "path": path})
            except (ValueError, json.JSONDecodeError) as exc:
                self._send(400, {"error": f"bad request body: {exc}"})
            except Exception as exc:  # pragma: no cover
                self._send(500, {"error": f"internal error: {exc}"})

        def _query(self) -> Dict[str, str]:
            from urllib.parse import parse_qs, urlparse

            qs = urlparse(self.path).query
            return {k: v[-1] for k, v in parse_qs(qs).items()}

    return Handler


class Config:
    def __init__(self, max_unfinished: int, max_execution_slots: int, lease_seconds: float):
        self.max_unfinished = max_unfinished
        self.max_execution_slots = max_execution_slots
        self.lease_seconds = lease_seconds


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="校准队列服务")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--db", default="./data/queue/queue.db")
    parser.add_argument(
        "--max-unfinished",
        type=int,
        default=int(os.environ.get("MAX_UNFINISHED", "100")),
        help="未完成请求（QUEUED+RUNNING）数量上限，满了提交返回 503",
    )
    parser.add_argument(
        "--max-execution-slots",
        type=int,
        default=int(os.environ.get("MAX_EXECUTION_SLOTS", "2")),
        help="全局同时运行的校准数上限",
    )
    parser.add_argument(
        "--lease-seconds",
        type=float,
        default=float(os.environ.get("LEASE_SECONDS", "15")),
        help="默认租约时长（秒）",
    )
    args = parser.parse_args(argv)

    if args.max_unfinished <= 0 or args.max_execution_slots <= 0:
        parser.error("上限参数必须为正数")

    store = QueueStore(args.db)
    cfg = Config(args.max_unfinished, args.max_execution_slots, args.lease_seconds)
    httpd = ThreadingHTTPServer((args.host, args.port), make_handler(store, cfg))
    httpd.daemon_threads = True
    actual_port = httpd.server_address[1]
    print(
        f"[queue] listening on http://{args.host}:{actual_port} db={os.path.abspath(args.db)} "
        f"max_unfinished={args.max_unfinished} max_execution_slots={args.max_execution_slots} "
        f"lease_seconds={args.lease_seconds}",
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

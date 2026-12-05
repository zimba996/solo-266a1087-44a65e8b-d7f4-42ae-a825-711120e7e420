"""轻量持久化任务队列。

- 提交即写 jobs 表（queued）并放入进程内 queue.Queue；
- 单个 worker 线程按 FIFO 串行执行 merge / create_order，与合库写事务天然互斥；
- 记录 enqueued/started/finished 毫秒时间戳，页面据此显示“实际等待时长”；
- 进程重启时把残留 running 重置为 queued 并恢复队列（合库/开单均为事务性写入）。

自测时可关闭后台线程，由测试调用 drain()/process(uuid) 同步执行。
"""
from __future__ import annotations

import json
import logging
import queue
import sqlite3
import threading
import uuid
from collections.abc import Callable
from typing import Any

from .db import connect, now_ms, now_text

log = logging.getLogger("store_merge.queue")

Handler = Callable[[dict[str, Any], sqlite3.Row | None], dict[str, Any]]


class JobQueue:
    def __init__(self, db_path: str):
        self.db_path = str(db_path)
        self._q: queue.Queue[str | None] = queue.Queue()
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._handlers: dict[str, Handler] = {}

    def register(self, kind: str, handler: Handler) -> None:
        self._handlers[kind] = handler

    # ------------------------------------------------------------ 生命周期
    def start(self) -> None:
        self._recover_pending()
        self._thread = threading.Thread(target=self._worker_loop, name="job-worker", daemon=True)
        self._thread.start()
        log.info("job worker started")

    def stop(self) -> None:
        self._stop.set()
        self._q.put(None)  # 唤醒可能阻塞在 get(timeout) 的 worker
        if self._thread is not None:
            self._thread.join(timeout=5)

    def is_worker_alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def _recover_pending(self) -> None:
        con = connect(self.db_path)
        try:
            con.execute("UPDATE jobs SET status='queued' WHERE status='running'")
            con.commit()
            rows = con.execute(
                "SELECT job_uuid FROM jobs WHERE status='queued' ORDER BY id"
            ).fetchall()
        finally:
            con.close()
        for row in rows:
            self._q.put(row["job_uuid"])
        if rows:
            log.info("recovered %d queued jobs", len(rows))

    # ------------------------------------------------------------ 提交
    def enqueue(self, kind: str, payload: dict[str, Any]) -> dict[str, Any]:
        job_uuid = uuid.uuid4().hex
        con = connect(self.db_path)
        try:
            cur = con.execute(
                """INSERT INTO jobs(
                       job_uuid, kind, status, payload, enqueued_at, enqueued_ms)
                   VALUES (?, ?, 'queued', ?, ?, ?)""",
                (job_uuid, kind, json.dumps(payload, ensure_ascii=False), now_text(), now_ms()),
            )
            con.commit()
            job_id = int(cur.lastrowid)
        finally:
            con.close()
        self._q.put(job_uuid)
        return {"id": job_id, "job_uuid": job_uuid}

    # ------------------------------------------------------------ 执行
    def _worker_loop(self) -> None:
        while not self._stop.is_set():
            try:
                item = self._q.get(timeout=0.5)
            except queue.Empty:
                continue
            if item is None:
                break
            try:
                self.process(item)
            except Exception:
                log.exception("unexpected error processing job %s", item)

    def drain(self) -> int:
        """同步处理队列中当前所有任务（测试用），返回处理数量。"""
        count = 0
        while True:
            try:
                item = self._q.get_nowait()
            except queue.Empty:
                break
            if item is None:
                continue
            self.process(item)
            count += 1
        return count

    def process(self, job_uuid: str) -> None:
        con = connect(self.db_path)
        claimed = False
        try:
            job = con.execute("SELECT * FROM jobs WHERE job_uuid=?", (job_uuid,)).fetchone()
            if job is None or job["status"] in ("succeeded", "failed"):
                return
            started_text = now_text()
            started_ms = now_ms()
            queue_wait_ms = max(0, started_ms - int(job["enqueued_ms"] or started_ms))
            # 原子领取：只有仍为 queued 的任务能被置为 running，避免多执行者重复处理
            cur = con.execute(
                "UPDATE jobs SET status='running', started_at=?, started_ms=?, queue_wait_ms=? "
                "WHERE id=? AND status='queued'",
                (started_text, started_ms, queue_wait_ms, job["id"]),
            )
            con.commit()
            claimed = cur.rowcount > 0
        finally:
            con.close()
        if not claimed:
            return

        payload = json.loads(job["payload"] or "{}")
        handler = self._handlers.get(job["kind"])
        if handler is None:
            self._finish_failed(job, f"未知任务类型: {job['kind']}", started_ms)
            return

        try:
            result = handler(payload, job) or {}
            self._finish_succeeded(job, result, started_ms)
        except Exception as exc:
            log.exception("job %s (%s) failed", job_uuid, job["kind"])
            self._finish_failed(job, f"{type(exc).__name__}: {exc}", started_ms)

    def _finish_succeeded(self, job: sqlite3.Row, result: dict[str, Any], started_ms: int) -> None:
        finished_ms = now_ms()
        con = connect(self.db_path)
        try:
            con.execute(
                """UPDATE jobs
                   SET status='succeeded', result=?, finished_at=?, finished_ms=?,
                       process_ms=?, total_wait_ms=?
                   WHERE id=?""",
                (
                    json.dumps(result, ensure_ascii=False),
                    now_text(),
                    finished_ms,
                    max(0, finished_ms - started_ms),
                    max(0, finished_ms - int(job["enqueued_ms"])),
                    job["id"],
                ),
            )
            con.commit()
        finally:
            con.close()

    def _finish_failed(self, job: sqlite3.Row, error: str, started_ms: int) -> None:
        finished_ms = now_ms()
        con = connect(self.db_path)
        try:
            con.execute(
                """UPDATE jobs
                   SET status='failed', error=?, finished_at=?, finished_ms=?,
                       process_ms=?, total_wait_ms=?
                   WHERE id=?""",
                (
                    error[:2000],
                    now_text(),
                    finished_ms,
                    max(0, finished_ms - started_ms),
                    max(0, finished_ms - int(job["enqueued_ms"])),
                    job["id"],
                ),
            )
            con.commit()
        finally:
            con.close()


def get_job(db_path: str, job_uuid: str) -> sqlite3.Row | None:
    con = connect(db_path)
    try:
        return con.execute("SELECT * FROM jobs WHERE job_uuid=?", (job_uuid,)).fetchone()
    finally:
        con.close()

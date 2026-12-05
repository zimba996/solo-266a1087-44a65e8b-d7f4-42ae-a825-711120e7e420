"""合库两阶段流水线：并发只读校验 + 按登记顺序串行入库。

背景
----
旧实现把“分库校验（大分库可能很慢）”和“中心开单”放进同一条 FIFO 任务队列，
大分库校验期间中心开单只能排队。本模块把合库拆成两个阶段：

1. **校验阶段（Validation）**：线程池并发执行 ``services.inspect_branch``
   （只读打开上传分库，不触碰中心库写锁）。各批次可以乱序完成校验——
   后登记的批次完全可能先通过校验。校验失败（schema/数据/孤儿明细）立即把
   批次置为终态 ``failed``，不产生任何中心数据。
2. **入库阶段（Commit）**：唯一的协调线程始终挑选 ``id`` 最小（即登记顺序最早）
   的未终态批次；只有当它已经 ``validated`` 时才在单个 ``BEGIN IMMEDIATE``
   事务内迁入。因此**所有分库都严格按合库任务的登记顺序入库**，与校验完成
   先后无关；某批失败后协调器直接处理下一批，永不中断。

中心开单走独立的 ``queue.JobQueue`` 通道，其短事务与本流水线的校验阶段完全
不互斥；只在合库大事务提交的瞬间与写锁串行（SQLite WAL + busy_timeout）。

持久化与恢复
------------
批次状态全部落在 ``merge_batches`` 表。进程被杀/重启后：
- ``succeeded`` / ``failed`` 是终态，单号对照与统计原样保留；
- 残留的 ``queued/validating/validated/merging`` 以及旧版 ``processing``
  在启动时统一重置为 ``queued`` 重新走校验+入库。合库写入在单个事务内、
  且批次成功状态与数据同事务提交，所以重跑不会产生重复/半截数据。

测试可关闭后台线程后调用 :meth:`MergePipeline.drain` 同步跑完整条流水线。
"""
from __future__ import annotations

import logging
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from .db import connect, now_ms, now_text
from .services import (
    BranchData,
    MergeError,
    OrphanDetailError,
    _apply_merge_transaction,
    inspect_branch,
    mark_batch_failed,
)

log = logging.getLogger("store_merge.pipeline")

# 批次状态
ST_QUEUED = "queued"                # 已登记，待校验
ST_VALIDATING = "validating"        # 校验中
ST_VALIDATED = "validated"          # 校验通过，等待登记顺序
ST_MERGING = "merging"              # 入库事务中
ST_SUCCEEDED = "succeeded"
ST_FAILED = "failed"


class MergePipeline:
    """校验线程池 + 单线程顺序入库协调器。"""

    def __init__(self, db_path: str, validate_workers: int = 2) -> None:
        self.db_path = str(db_path)
        self.validate_workers = max(1, int(validate_workers))
        self._pool = ThreadPoolExecutor(
            max_workers=self.validate_workers, thread_name_prefix="branch-validate"
        )
        self._coord_thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._started = False
        # 本进程内已校验通过、等待协调器入库的解析结果（batch_id -> BranchData）。
        # 重启后内存清空，会依据持久化状态重新校验，不依赖这里。
        self._branches: dict[int, BranchData] = {}
        self._branches_lock = threading.Lock()
        self._inflight: set[int] = set()
        self._inflight_lock = threading.Lock()

    # ------------------------------------------------------------ 生命周期
    def start(self) -> None:
        if self._started:
            return
        recovered = self.recover_interrupted()
        self._stop.clear()
        self._coord_thread = threading.Thread(
            target=self._coordinator_loop, name="merge-coordinator", daemon=True
        )
        self._coord_thread.start()
        self._started = True
        for batch_id in recovered:
            self.register(batch_id)
        log.info(
            "merge pipeline started (validate_workers=%d, recovered=%d)",
            self.validate_workers,
            len(recovered),
        )

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._coord_thread is not None:
            self._coord_thread.join(timeout=5)
        self._pool.shutdown(wait=False, cancel_futures=True)
        self._started = False

    def is_alive(self) -> bool:
        return self._coord_thread is not None and self._coord_thread.is_alive()

    def recover_interrupted(self) -> list[int]:
        """把所有未终态批次恢复为 queued，返回需要重新处理的批次 id（按登记顺序）。"""
        con = connect(self.db_path, autocommit=True)
        try:
            rows = con.execute(
                "SELECT id, status FROM merge_batches "
                "WHERE status IN ('queued','validating','validated','merging','processing') "
                "ORDER BY id"
            ).fetchall()
            interrupted = [r["id"] for r in rows if r["status"] != ST_QUEUED]
            con.execute(
                "UPDATE merge_batches SET status='queued' "
                "WHERE status IN ('validating','validated','merging','processing')"
            )
            con.commit()
        finally:
            con.close()
        if interrupted:
            log.warning(
                "recovered %d interrupted batches %s -> queued（已入库成功的批次不受影响）",
                len(interrupted), interrupted,
            )
        return [r["id"] for r in rows]

    # ------------------------------------------------------------ 登记入口
    def register(self, batch_id: int) -> None:
        """新批次（或重启恢复的批次）提交校验。后台线程未启动时为空操作，
        由测试/调用方改用 :meth:`drain` 同步驱动。"""
        if not self._started:
            return
        with self._inflight_lock:
            if batch_id in self._inflight:
                return
            self._inflight.add(batch_id)
        self._pool.submit(self._validation_worker, batch_id)

    def counts(self) -> dict[str, int]:
        con = connect(self.db_path)
        try:
            rows = con.execute(
                "SELECT status, COUNT(*) c FROM merge_batches GROUP BY status"
            ).fetchall()
        finally:
            con.close()
        out = {s: 0 for s in (
            ST_QUEUED, ST_VALIDATING, ST_VALIDATED, ST_MERGING, ST_SUCCEEDED, ST_FAILED
        )}
        for r in rows:
            out[r["status"]] = out.get(r["status"], 0) + int(r["c"])
        return out

    # ------------------------------------------------------------ 校验阶段
    def _validation_worker(self, batch_id: int) -> None:
        try:
            self.validate_batch(batch_id)
        except Exception:
            log.exception("validation worker crashed for batch #%s", batch_id)
        finally:
            with self._inflight_lock:
                self._inflight.discard(batch_id)
            self._wake.set()

    def validate_batch(self, batch_id: int) -> bool:
        """执行一个批次的只读校验并落状态。返回是否校验通过。同步/线程均可调用。"""
        con = connect(self.db_path, autocommit=True)
        try:
            batch = con.execute(
                "SELECT * FROM merge_batches WHERE id=?", (batch_id,)
            ).fetchone()
            if batch is None:
                log.error("batch #%s disappeared before validation", batch_id)
                return False
            if batch["status"] != ST_QUEUED:
                # 已被其他执行者处理（例如同步 drain 与线程并存的极端测试）
                return batch["status"] == ST_VALIDATED

            started_ms = now_ms()
            cur = con.execute(
                "UPDATE merge_batches SET status=?, validate_started_at=?, "
                "validate_started_ms=?, started_at=COALESCE(started_at, ?) "
                "WHERE id=? AND status=?",
                (ST_VALIDATING, now_text(), started_ms, now_text(), batch_id, ST_QUEUED),
            )
            con.commit()
            if cur.rowcount == 0:
                return False

            delay_ms = int(batch["validate_delay_ms"] or 0)
            if delay_ms > 0:
                log.info("batch #%s 模拟慢校验等待 %dms", batch_id, delay_ms)
                time.sleep(delay_ms / 1000.0)

            try:
                branch = inspect_branch(batch["file_path"])
            except OrphanDetailError as exc:
                self._fail_validation(batch_id, exc.kind, str(exc),
                                      total_orders=exc.total_orders,
                                      total_items=exc.total_items,
                                      started_ms=started_ms)
                return False
            except MergeError as exc:
                self._fail_validation(batch_id, exc.kind,
                                      f"{type(exc).__name__}: {exc}" if not str(exc) else str(exc),
                                      started_ms=started_ms)
                return False

            finished_ms = now_ms()
            with self._branches_lock:
                self._branches[batch_id] = branch
            con.execute(
                "UPDATE merge_batches SET status=?, validated_at=?, validated_ms=?, "
                "validation_ms=? WHERE id=?",
                (ST_VALIDATED, now_text(), finished_ms,
                 max(0, finished_ms - started_ms), batch_id),
            )
            con.commit()
            log.info(
                "batch #%s (%s) 校验通过：%d 单 / %d 明细，用时 %dms，等待登记顺序入库",
                batch_id, batch["store_code"], len(branch.orders), len(branch.items),
                max(0, finished_ms - started_ms),
            )
            return True
        finally:
            con.close()

    def _fail_validation(self, batch_id: int, kind: str, message: str, *,
                         started_ms: int, **counts: int) -> None:
        finished_ms = now_ms()
        mark_batch_failed(
            self.db_path, batch_id, kind, message,
            total_orders=counts.get("total_orders", 0),
            total_items=counts.get("total_items", 0),
        )
        # 补上校验耗时（mark_batch_failed 只写终态时间）
        con = connect(self.db_path, autocommit=True)
        try:
            con.execute(
                "UPDATE merge_batches SET validation_ms=? WHERE id=?",
                (max(0, finished_ms - started_ms), batch_id),
            )
            con.commit()
        finally:
            con.close()
        log.warning("batch #%s 校验失败 kind=%s: %s", batch_id, kind, message[:200])
        self._wake.set()

    # ------------------------------------------------------------ 入库阶段（严格顺序）
    def _coordinator_loop(self) -> None:
        while not self._stop.is_set():
            try:
                progressed = self._commit_earliest_ready()
            except Exception:
                log.exception("merge coordinator iteration failed")
                progressed = False
            if progressed:
                continue
            self._wake.wait(timeout=0.2)
            self._wake.clear()

    def _earliest_open_batch(self) -> Any:
        con = connect(self.db_path)
        try:
            return con.execute(
                "SELECT * FROM merge_batches "
                "WHERE status NOT IN ('succeeded','failed') ORDER BY id LIMIT 1"
            ).fetchone()
        finally:
            con.close()

    def _commit_earliest_ready(self) -> bool:
        """挑选登记顺序最早的未终态批次；仅当其校验通过时入库。返回是否处理了一批。"""
        batch = self._earliest_open_batch()
        if batch is None or batch["status"] != ST_VALIDATED:
            return False

        with self._branches_lock:
            branch = self._branches.pop(batch["id"], None)
        if branch is None:
            # 防御：解析结果不在本进程内存（理论上 start 恢复路径已重新校验）。
            log.info("batch #%s 无内存校验结果，重新只读校验后入库", batch["id"])
            if not self.validate_batch(batch["id"]):
                return True  # 已落为 failed
            batch = self._earliest_open_batch()
            if batch is None or batch["status"] != ST_VALIDATED:
                return True
            with self._branches_lock:
                branch = self._branches.pop(batch["id"], None)
            if branch is None:  # 仍然没有则直接读文件
                branch = inspect_branch(batch["file_path"])

        self._commit_batch(batch, branch)
        return True

    def _commit_batch(self, batch: Any, branch: BranchData) -> None:
        batch_id = int(batch["id"])
        started_ms = now_ms()
        validated_ms = int(batch["validated_ms"] or 0)

        con = connect(self.db_path, autocommit=True)
        try:
            # 原子占位：只有 validated 能进入 merging，避免任何重复提交
            cur = con.execute(
                "UPDATE merge_batches SET status=?, merge_started_at=?, merge_started_ms=?, "
                "merge_wait_ms=? WHERE id=? AND status=?",
                (
                    ST_MERGING, now_text(), started_ms,
                    max(0, started_ms - validated_ms) if validated_ms else 0,
                    batch_id, ST_VALIDATED,
                ),
            )
            con.commit()
            if cur.rowcount == 0:
                log.info("batch #%s 已被其他执行者占位，跳过", batch_id)
                return

            try:
                con.execute("BEGIN IMMEDIATE")
                stats = _apply_merge_transaction(con, batch, branch)
                message = (
                    f"迁入订单 {stats['inserted_orders']} 张、明细 {stats['inserted_items']} 条、"
                    f"单号对照 {stats['mappings_count']} 条；重号换号 {stats['renumbered']} 张"
                    + (f"；跳过已入库原单 {stats['skipped_existing']} 张"
                       if stats["skipped_existing"] else "")
                )
                finished_ms = now_ms()
                con.execute(
                    """UPDATE merge_batches
                       SET status='succeeded', finished_at=?, finished_ms=?, merge_ms=?,
                           message=?, total_orders=?, total_items=?, inserted_orders=?,
                           inserted_items=?, renumbered=?, skipped_existing=?, mappings_count=?
                       WHERE id=?""",
                    (
                        now_text(), finished_ms, max(0, finished_ms - started_ms), message,
                        stats["total_orders"], stats["total_items"],
                        stats["inserted_orders"], stats["inserted_items"],
                        stats["renumbered"], stats["skipped_existing"],
                        stats["mappings_count"], batch_id,
                    ),
                )
                con.execute("COMMIT")
                log.info(
                    "batch #%s 按登记顺序入库成功：%s（入库事务 %dms，顺序等待 %dms）",
                    batch_id, message, max(0, finished_ms - started_ms),
                    max(0, started_ms - validated_ms) if validated_ms else 0,
                )
            except Exception as exc:
                try:
                    con.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                kind = getattr(exc, "kind", "merge_error")
                mark_batch_failed(
                    self.db_path, batch_id, kind, f"{type(exc).__name__}: {exc}"
                )
                log.exception("batch #%s 入库失败，已整体回滚并继续下一批", batch_id)
        finally:
            con.close()
        self._wake.set()

    # ------------------------------------------------------------ 测试同步驱动
    def drain(self, max_rounds: int = 100000) -> dict[str, int]:
        """同步跑完整条流水线直到没有未终态批次（pytest / 脚本使用）。

        每轮取登记顺序最早的未终态批次：queued 则同步校验，validated 则同步入库。
        因此测试路径同样满足“入库严格按 id 顺序”。
        """
        result = {"validated": 0, "committed": 0, "failed": 0}
        for _ in range(max_rounds):
            batch = self._earliest_open_batch()
            if batch is None:
                break
            status = batch["status"]
            if status == ST_QUEUED:
                ok = self.validate_batch(int(batch["id"]))
                result["validated"] += 1
                if not ok and self._batch_terminal_failed(int(batch["id"])):
                    result["failed"] += 1
            elif status == ST_VALIDATED:
                with self._branches_lock:
                    branch = self._branches.pop(int(batch["id"]), None)
                if branch is None:
                    branch = inspect_branch(batch["file_path"])
                self._commit_batch(batch, branch)
                result["committed"] += 1
                if self._batch_terminal_failed(int(batch["id"])):
                    result["failed"] += 1
            else:
                # validating / merging 残留（同步驱动下不应出现）：重置为 queued 重来
                con = connect(self.db_path, autocommit=True)
                try:
                    con.execute(
                        "UPDATE merge_batches SET status='queued' WHERE id=?",
                        (int(batch["id"]),),
                    )
                    con.commit()
                finally:
                    con.close()
        return result

    def _batch_terminal_failed(self, batch_id: int) -> bool:
        con = connect(self.db_path)
        try:
            row = con.execute(
                "SELECT status FROM merge_batches WHERE id=?", (batch_id,)
            ).fetchone()
            return row is not None and row["status"] == ST_FAILED
        finally:
            con.close()

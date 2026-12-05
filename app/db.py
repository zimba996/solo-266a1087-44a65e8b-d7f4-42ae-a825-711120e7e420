"""SQLite 连接与初始化工具。

中心库启用 WAL + busy_timeout：Web 请求线程会短事务写入 jobs/batches，
后台队列线程串行执行真正的合库/开单写事务，冲突时等待而不是立刻报错。
"""
from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from typing import Any

SCHEMA_PATH = Path(__file__).with_name("schema.sql")

# 旧版本 merge_batches 缺少的列：启动时幂等 ALTER TABLE 补齐，
# 保证“用原数据卷重启”时旧库（含上一版交付的数据卷）也能升级到两阶段流水线。
BATCH_ADDED_COLUMNS: dict[str, str] = {
    "registered_ms": "INTEGER NOT NULL DEFAULT 0",
    "validate_delay_ms": "INTEGER NOT NULL DEFAULT 0",
    "validate_started_at": "TEXT",
    "validate_started_ms": "INTEGER NOT NULL DEFAULT 0",
    "validated_at": "TEXT",
    "validated_ms": "INTEGER NOT NULL DEFAULT 0",
    "validation_ms": "INTEGER NOT NULL DEFAULT 0",
    "merge_started_at": "TEXT",
    "merge_started_ms": "INTEGER NOT NULL DEFAULT 0",
    "merge_wait_ms": "INTEGER NOT NULL DEFAULT 0",
    "finished_ms": "INTEGER NOT NULL DEFAULT 0",
    "merge_ms": "INTEGER NOT NULL DEFAULT 0",
}


def now_text() -> str:
    """本地时间文本，毫秒精度，可直接字符串排序。"""
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()) + f".{int(time.time() * 1000) % 1000:03d}"


def now_ms() -> int:
    return int(time.time() * 1000)


def connect(db_path: str | Path, *, autocommit: bool = False) -> sqlite3.Connection:
    """打开中心库连接。

    autocommit=True 时使用 isolation_level=None，由调用方显式 BEGIN/COMMIT，
    用于合库这种需要精确原子边界的长事务。
    """
    db_path = str(db_path)
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(
        db_path,
        timeout=60.0,
        isolation_level=None if autocommit else "",
        check_same_thread=False,
    )
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA busy_timeout=60000")
    con.execute("PRAGMA foreign_keys=ON")
    return con


def _migrate(con: sqlite3.Connection) -> None:
    """对已存在的旧库补齐新增列与索引（CREATE TABLE IF NOT EXISTS 不会改已有表）。"""
    cols = {str(r["name"]).lower() for r in con.execute("PRAGMA table_info(merge_batches)")}
    for name, ddl in BATCH_ADDED_COLUMNS.items():
        if name.lower() not in cols:
            con.execute(f"ALTER TABLE merge_batches ADD COLUMN {name} {ddl}")
    con.execute("CREATE INDEX IF NOT EXISTS idx_batches_status_id ON merge_batches(status, id)")


def init_db(db_path: str | Path) -> None:
    con = connect(db_path, autocommit=True)
    try:
        con.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))
        _migrate(con)
    finally:
        con.close()


def query_one(db_path: str | Path, sql: str, params: tuple[Any, ...] = ()) -> sqlite3.Row | None:
    con = connect(db_path)
    try:
        return con.execute(sql, params).fetchone()
    finally:
        con.close()


def query_all(db_path: str | Path, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
    con = connect(db_path)
    try:
        return con.execute(sql, params).fetchall()
    finally:
        con.close()

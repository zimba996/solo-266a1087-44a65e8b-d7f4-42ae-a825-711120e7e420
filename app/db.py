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


def init_db(db_path: str | Path) -> None:
    con = connect(db_path, autocommit=True)
    try:
        con.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))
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

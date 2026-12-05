"""核心业务逻辑：分库校验、原子合库、重号换号、中心开单、单号对照查询。

关键规则：
1. 只有与中心库现有 order_no 重号的迁入旧单才换号，换号格式 `原单号-门店编码`，
   仍冲突时追加 -2/-3；不重号则保留原单号。
2. 所有迁入订单（含未换号）都写 number_mappings，客服凭 门店+原单号 可查。
3. 明细按原单号跟随订单；发现孤儿明细（明细的 order_no 在订单表中不存在）时，
   合库事务整体回滚，订单、明细、对照均不生效。
4. 重号判定以合库时中心库已入库的单号集合为准（入库在先者保留单号）。
"""
from __future__ import annotations

import hashlib
import sqlite3
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .db import connect, now_ms, now_text


class MergeError(Exception):
    """合库/开单业务错误基类，kind 写入批次与任务的 error_kind。"""

    kind = "merge_error"


class BranchSchemaError(MergeError):
    kind = "schema"


class BranchDataError(MergeError):
    kind = "data"


class OrphanDetailError(MergeError):
    kind = "orphan_detail"

    def __init__(self, missing: list[str], shown: int, total_orders: int, total_items: int):
        self.missing = missing
        self.shown = shown
        self.total_orders = total_orders
        self.total_items = total_items
        preview = "、".join(missing[:10])
        more = " 等" if len(missing) > 10 else ""
        super().__init__(
            f"发现 {len(missing)} 个明细单号在订单表中找不到原单（如 {preview}{more}）；"
            f"本批 {total_orders} 张订单、{total_items} 条明细及单号对照全部不生效。"
        )


class OrderValidationError(MergeError):
    kind = "validation"


class OrderNoConflictError(MergeError):
    kind = "order_no_conflict"


# ---------------------------------------------------------------- 分库结构识别

ORDER_TABLE_CANDIDATES = ["orders", "order", "order_main", "订单"]
ITEM_TABLE_CANDIDATES = ["order_items", "order_item", "items", "order_details", "details", "订单明细", "明细"]

ORDER_COLUMNS: dict[str, list[str]] = {
    "order_no": ["order_no", "order_number", "orderno", "order_sn", "bill_no", "order_code", "单号"],
    "store_code": ["store_code", "store_id", "shop_code", "store_no", "store", "门店编码"],
    "store_name": ["store_name", "shop_name", "store_title", "门店名称"],
    "customer_name": ["customer_name", "customer", "buyer_name", "client", "客户名称", "客户"],
    "contact": ["contact", "phone", "mobile", "customer_phone", "联系电话", "联系方式"],
    "total_amount": ["total_amount", "order_total", "total_price", "total", "amount", "total_money", "金额"],
    "status": ["status", "order_status", "state", "状态"],
    "occurred_at": ["order_time", "created_at", "create_time", "order_date", "ordered_at", "下单时间"],
    "remark": ["remark", "note", "memo", "comments", "备注"],
}

ITEM_COLUMNS: dict[str, list[str]] = {
    "order_no": ["order_no", "order_number", "orderno", "order_sn", "bill_no", "order_code", "单号"],
    "line_no": ["line_no", "line_seq", "seq", "line", "sort_no", "行号"],
    "sku": ["sku", "product_code", "goods_code", "item_code", "sku_code", "商品编码"],
    "product_name": ["product_name", "goods_name", "item_name", "name", "product", "商品名称"],
    "quantity": ["quantity", "qty", "num", "count", "goods_qty", "数量"],
    "unit_price": ["unit_price", "price", "unit_price_amount", "单价"],
    "amount": ["amount", "subtotal", "line_amount", "line_total", "total_price", "金额"],
}


@dataclass
class BranchData:
    order_table: str
    item_table: str
    orders: list[dict[str, Any]] = field(default_factory=list)
    items: list[dict[str, Any]] = field(default_factory=list)


def sha256_file(path: str | Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            block = f.read(chunk)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _table_columns(con: sqlite3.Connection, table: str) -> dict[str, str]:
    """返回 {小写列名: 实际列名}（SQLite 列名大小写不敏感）。"""
    out: dict[str, str] = {}
    for row in con.execute(f"PRAGMA table_info({_quote_ident(table)})"):
        out[str(row["name"]).lower()] = row["name"]
    return out


def _resolve_column(cols: dict[str, str], candidates: list[str]) -> str | None:
    for cand in candidates:
        actual = cols.get(cand.lower())
        if actual is not None:
            return actual
    return None


def _text(v: Any) -> str:
    if v is None:
        return ""
    return str(v).strip()


def _number(v: Any, default: float = 0.0) -> float:
    if v is None or v == "":
        return default
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip().replace(",", "").replace("¥", "").replace("￥", "").replace(" ", "")
    try:
        return float(s)
    except ValueError:
        return default


def _pick_table(user_tables: list[str], candidates: list[str]) -> str | None:
    lower_map = {t.lower(): t for t in user_tables}
    for cand in candidates:
        hit = lower_map.get(cand.lower())
        if hit is not None:
            return hit
    return None


def inspect_branch(path: str | Path) -> BranchData:
    """以只读方式打开分库，识别两张表并做结构/数据/孤儿明细校验。

    本函数不触碰中心库；任何校验失败都不会产生中心库写入。
    """
    uri = f"file:{Path(path).as_posix()}?mode=ro"
    con = sqlite3.connect(uri, uri=True, timeout=15)
    con.row_factory = sqlite3.Row
    try:
        try:
            rows = con.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        except sqlite3.DatabaseError as exc:
            raise BranchSchemaError(
                f"上传文件不是有效的 SQLite 数据库或已损坏，无法读取订单/明细表：{exc}"
            ) from exc
        user_tables = [r[0] for r in rows if not str(r[0]).startswith("sqlite_")]

        order_table = _pick_table(user_tables, ORDER_TABLE_CANDIDATES)
        item_table = _pick_table(user_tables, ITEM_TABLE_CANDIDATES)
        if order_table is None:
            raise BranchSchemaError(
                f"分库中找不到订单表（需要 orders）。该文件包含的用户表：{user_tables or '无'}"
            )
        if item_table is None:
            raise BranchSchemaError(
                f"分库中找不到明细表（需要 order_items）。该文件包含的用户表：{user_tables or '无'}"
            )
        extra = [t for t in user_tables if t != order_table and t != item_table]
        if extra:
            raise BranchSchemaError(
                f"分库只能包含订单、明细两张表，发现额外表 {extra}；请移除后重新上传。"
            )

        ocols = _table_columns(con, order_table)
        icols = _table_columns(con, item_table)
        o_no_col = _resolve_column(ocols, ORDER_COLUMNS["order_no"])
        i_no_col = _resolve_column(icols, ITEM_COLUMNS["order_no"])
        if not o_no_col:
            raise BranchSchemaError(f"订单表 {order_table} 缺少单号列（候选：{ORDER_COLUMNS['order_no']}）")
        if not i_no_col:
            raise BranchSchemaError(f"明细表 {item_table} 缺少关联原单号列（候选：{ITEM_COLUMNS['order_no']}）")

        o_select: list[tuple[str, str]] = []
        for canonical, candidates in ORDER_COLUMNS.items():
            actual = o_no_col if canonical == "order_no" else _resolve_column(ocols, candidates)
            if actual:
                o_select.append((canonical, actual))
        i_select: list[tuple[str, str]] = []
        for canonical, candidates in ITEM_COLUMNS.items():
            actual = i_no_col if canonical == "order_no" else _resolve_column(icols, candidates)
            if actual:
                i_select.append((canonical, actual))

        o_sql = "SELECT " + ", ".join(
            f"{_quote_ident(actual)} AS {_quote_ident(canonical)}" for canonical, actual in o_select
        ) + f" FROM {_quote_ident(order_table)}"
        i_sql = "SELECT " + ", ".join(
            f"{_quote_ident(actual)} AS {_quote_ident(canonical)}" for canonical, actual in i_select
        ) + f" FROM {_quote_ident(item_table)}"

        orders: list[dict[str, Any]] = []
        for row in con.execute(o_sql):
            d = {canonical: row[canonical] for canonical, _ in o_select}
            order_no = _text(d.get("order_no"))
            if not order_no:
                raise BranchDataError(f"订单表 {order_table} 中存在空单号记录，无法迁入。")
            orders.append(
                {
                    "order_no": order_no,
                    "store_code": _text(d.get("store_code")),
                    "store_name": _text(d.get("store_name")),
                    "customer_name": _text(d.get("customer_name")),
                    "contact": _text(d.get("contact")),
                    "total_amount": _number(d.get("total_amount")),
                    "status": _text(d.get("status")),
                    "occurred_at": _text(d.get("occurred_at")),
                    "remark": _text(d.get("remark")),
                }
            )

        seen: set[str] = set()
        dup: list[str] = []
        for o in orders:
            if o["order_no"] in seen:
                dup.append(o["order_no"])
            seen.add(o["order_no"])
        if dup:
            raise BranchDataError(
                f"订单表内存在重复原单号 {sorted(set(dup))[:10]}；分库订单单号必须唯一。"
            )

        items: list[dict[str, Any]] = []
        for row in con.execute(i_sql):
            d = {canonical: row[canonical] for canonical, _ in i_select}
            order_no = _text(d.get("order_no"))
            qty = _number(d.get("quantity"), 0.0)
            price = _number(d.get("unit_price"), 0.0)
            amount = _number(d.get("amount"), 0.0)
            if not amount:
                amount = round(qty * price, 2)
            items.append(
                {
                    "order_no": order_no,
                    "line_no": int(_number(d.get("line_no"), 0)),
                    "sku": _text(d.get("sku")),
                    "product_name": _text(d.get("product_name")),
                    "quantity": qty,
                    "unit_price": price,
                    "amount": round(amount, 2),
                }
            )

        order_nos = {o["order_no"] for o in orders}
        missing = sorted({it["order_no"] for it in items if it["order_no"] not in order_nos})
        if missing:
            raise OrphanDetailError(missing, len(missing), len(orders), len(items))

        return BranchData(order_table=order_table, item_table=item_table, orders=orders, items=items)
    finally:
        con.close()


# ---------------------------------------------------------------- 批次管理

def new_batch_uuid() -> str:
    return uuid.uuid4().hex


def find_batch_by_file(db_path: str | Path, store_code: str, sha256: str) -> sqlite3.Row | None:
    con = connect(db_path)
    try:
        return con.execute(
            "SELECT * FROM merge_batches WHERE store_code=? AND file_sha256=?",
            (store_code, sha256),
        ).fetchone()
    finally:
        con.close()


def create_batch(
    db_path: str | Path,
    *,
    store_code: str,
    store_name: str,
    filename: str,
    file_path: str | Path,
    sha256: str,
    file_size: int,
    validate_delay_ms: int = 0,
) -> int:
    con = connect(db_path, autocommit=True)
    try:
        cur = con.execute(
            """INSERT INTO merge_batches(
                   batch_uuid, store_code, store_name, filename, file_path,
                   file_sha256, file_size, status, validate_delay_ms,
                   registered_ms, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?)""",
            (new_batch_uuid(), store_code, store_name, filename, str(file_path),
             sha256, file_size, max(0, int(validate_delay_ms)), now_ms(), now_text()),
        )
        con.execute(
            """INSERT INTO stores(store_code, store_name, created_at) VALUES (?, ?, ?)
               ON CONFLICT(store_code) DO UPDATE SET
                 store_name = CASE WHEN excluded.store_name <> ''
                                   THEN excluded.store_name ELSE stores.store_name END""",
            (store_code, store_name, now_text()),
        )
        return int(cur.lastrowid)
    finally:
        con.close()


def mark_batch_failed(db_path: str | Path, batch_id: int, kind: str, message: str,
                       **counts: int) -> None:
    con = connect(db_path, autocommit=True)
    try:
        con.execute(
            """UPDATE merge_batches
               SET status='failed', finished_at=?, finished_ms=?, error_kind=?, message=?,
                   total_orders=CASE WHEN ? > 0 THEN ? ELSE total_orders END,
                   total_items=CASE WHEN ? > 0 THEN ? ELSE total_items END
               WHERE id=?""",
            (now_text(), now_ms(), kind, message[:1000],
             counts.get("total_orders", 0), counts.get("total_orders", 0),
             counts.get("total_items", 0), counts.get("total_items", 0), batch_id),
        )
    finally:
        con.close()


# ---------------------------------------------------------------- 合库主流程

def _renumber_original(original_no: str, store_code: str, used: set[str]) -> str:
    """重号旧单换号：优先 `原单号-门店编码`，撞号则追加 -2/-3。"""
    base = f"{original_no}-{store_code}".strip("-") if store_code else f"{original_no}-M"
    candidate = base
    suffix = 2
    while candidate in used:
        candidate = f"{base}-{suffix}"
        suffix += 1
    return candidate


def _apply_merge_transaction(
    con: sqlite3.Connection, batch: sqlite3.Row, branch: BranchData
) -> dict[str, int]:
    """在已开启的 IMMEDIATE 事务内完成全部迁入；出错由调用方回滚。"""
    store_code = batch["store_code"]
    fallback_store_name = batch["store_name"] or ""
    ts = now_text()

    used_numbers: set[str] = {r[0] for r in con.execute("SELECT order_no FROM orders")}
    mapped_originals: set[str] = {
        r[0]
        for r in con.execute(
            "SELECT original_order_no FROM number_mappings WHERE store_code=?", (store_code,)
        )
    }
    items_by_order: dict[str, list[dict[str, Any]]] = {}
    for it in branch.items:
        items_by_order.setdefault(it["order_no"], []).append(it)

    stats = {
        "total_orders": len(branch.orders),
        "total_items": len(branch.items),
        "inserted_orders": 0,
        "inserted_items": 0,
        "renumbered": 0,
        "skipped_existing": 0,
        "mappings_count": 0,
    }

    for bo in branch.orders:
        original_no = bo["order_no"]

        # 同一门店的同一原单若已随更早的批次入库，按“入库在先”保留首次结果。
        if original_no in mapped_originals:
            stats["skipped_existing"] += 1
            continue

        target_no = original_no
        renumbered = 0
        if original_no in used_numbers:
            target_no = _renumber_original(original_no, store_code, used_numbers)
            renumbered = 1
            stats["renumbered"] += 1

        order_lines = items_by_order.get(original_no, [])
        total = bo["total_amount"]
        if not total:
            total = round(sum(it["amount"] for it in order_lines), 2)

        cur = con.execute(
            """INSERT INTO orders(
                   order_no, store_code, store_name, original_order_no, source, status,
                   customer_name, contact, remark, total_amount, item_count,
                   occurred_at, batch_id, created_at)
               VALUES (?, ?, ?, ?, 'merged', ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                target_no,
                store_code,
                bo["store_name"] or fallback_store_name,
                original_no,
                bo["status"] or "已迁入",
                bo["customer_name"],
                bo["contact"],
                bo["remark"],
                round(float(total), 2),
                len(order_lines),
                bo["occurred_at"],
                batch["id"],
                ts,
            ),
        )
        order_id = int(cur.lastrowid)

        for idx, it in enumerate(order_lines, start=1):
            con.execute(
                """INSERT INTO order_items(
                       order_id, line_no, sku, product_name, quantity, unit_price, amount, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    order_id,
                    it["line_no"] or idx,
                    it["sku"],
                    it["product_name"],
                    float(it["quantity"]),
                    float(it["unit_price"]),
                    round(float(it["amount"]), 2),
                    ts,
                ),
            )

        con.execute(
            """INSERT INTO number_mappings(
                   batch_id, store_code, store_name, original_order_no,
                   central_order_no, order_id, renumbered, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                batch["id"],
                store_code,
                bo["store_name"] or fallback_store_name,
                original_no,
                target_no,
                order_id,
                renumbered,
                ts,
            ),
        )

        used_numbers.add(target_no)
        used_numbers.add(original_no)
        mapped_originals.add(original_no)
        stats["inserted_orders"] += 1
        stats["inserted_items"] += len(order_lines)
        stats["mappings_count"] += 1

    return stats


def _rollback_if_active(con: sqlite3.Connection) -> None:
    try:
        con.execute("ROLLBACK")
    except sqlite3.Error:
        pass  # 没有活动事务（校验阶段失败时尚未 BEGIN）


def run_merge(db_path: str | Path, batch_id: int, job_id: int | None = None) -> dict[str, Any]:
    """执行一个合库批次（由队列 worker 调用）。

    校验在事务外完成；所有写入在单个 IMMEDIATE 事务内，失败整体回滚，
    随后把批次状态落为 failed（批次自身的状态记录不属于“订单/明细/对照”数据）。
    """
    db_path = str(db_path)
    con = connect(db_path, autocommit=True)
    try:
        batch = con.execute("SELECT * FROM merge_batches WHERE id=?", (batch_id,)).fetchone()
        if batch is None:
            raise MergeError(f"合库批次不存在: id={batch_id}")

        con.execute(
            "UPDATE merge_batches SET status='processing', started_at=?, "
            "job_id=COALESCE(job_id, ?) WHERE id=?",
            (now_text(), job_id, batch_id),
        )

        # 1) 只读校验分库（结构、重复单号、孤儿明细）
        try:
            branch = inspect_branch(batch["file_path"])
        except OrphanDetailError as exc:
            _rollback_if_active(con)
            mark_batch_failed(
                db_path, batch_id, exc.kind, str(exc),
                total_orders=exc.total_orders, total_items=exc.total_items,
            )
            raise
        except MergeError as exc:
            _rollback_if_active(con)
            mark_batch_failed(db_path, batch_id, exc.kind, str(exc))
            raise

        # 2) 单事务迁入；任何写入期错误都整体回滚，三类数据均不生效
        try:
            con.execute("BEGIN IMMEDIATE")
            stats = _apply_merge_transaction(con, batch, branch)
            message = (
                f"迁入订单 {stats['inserted_orders']} 张、明细 {stats['inserted_items']} 条、"
                f"单号对照 {stats['mappings_count']} 条；重号换号 {stats['renumbered']} 张"
                + (f"；跳过已入库原单 {stats['skipped_existing']} 张" if stats["skipped_existing"] else "")
            )
            con.execute(
                """UPDATE merge_batches
                   SET status='succeeded', finished_at=?, message=?,
                       total_orders=?, total_items=?, inserted_orders=?, inserted_items=?,
                       renumbered=?, skipped_existing=?, mappings_count=?
                   WHERE id=?""",
                (
                    now_text(), message,
                    stats["total_orders"], stats["total_items"],
                    stats["inserted_orders"], stats["inserted_items"],
                    stats["renumbered"], stats["skipped_existing"], stats["mappings_count"],
                    batch_id,
                ),
            )
            con.execute("COMMIT")
        except Exception as exc:
            _rollback_if_active(con)
            kind = getattr(exc, "kind", "merge_error")
            mark_batch_failed(db_path, batch_id, kind, f"{type(exc).__name__}: {exc}")
            raise

        return {"batch_id": batch_id, "store_code": batch["store_code"], **stats, "message": message}
    finally:
        con.close()


def handle_merge(db_path: str | Path, payload: dict[str, Any], job: sqlite3.Row | None = None) -> dict[str, Any]:
    return run_merge(db_path, int(payload["batch_id"]), job_id=job["id"] if job is not None else None)


# ---------------------------------------------------------------- 中心开单

def _normalize_order_items(raw_items: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_items, list):
        raise OrderValidationError("明细数据格式不正确。")
    normalized: list[dict[str, Any]] = []
    for raw in raw_items:
        if not isinstance(raw, dict):
            continue
        name = _text(raw.get("product_name"))
        sku = _text(raw.get("sku"))
        qty = _number(raw.get("quantity"), 0.0)
        price = _number(raw.get("unit_price"), 0.0)
        if not name and not sku and qty == 0 and price == 0:
            continue  # 表单尾部空行
        if not name:
            raise OrderValidationError("每条明细都需要填写商品名称。")
        if qty <= 0:
            raise OrderValidationError(f"商品「{name}」的数量必须大于 0。")
        if price < 0:
            raise OrderValidationError(f"商品「{name}」的单价不能为负。")
        normalized.append(
            {
                "product_name": name,
                "sku": sku,
                "quantity": qty,
                "unit_price": price,
                "amount": round(qty * price, 2),
            }
        )
    if not normalized:
        raise OrderValidationError("中心订单至少需要一条有效明细。")
    return normalized


def _next_central_order_no(con: sqlite3.Connection, prefix: str) -> str:
    day = time.strftime("%Y%m%d")
    key = f"central_seq_{day}"
    row = con.execute("SELECT value FROM counters WHERE name=?", (key,)).fetchone()
    if row is None:
        con.execute("INSERT INTO counters(name, value) VALUES (?, 1)", (key,))
        seq = 1
    else:
        seq = int(row["value"]) + 1
        con.execute("UPDATE counters SET value=? WHERE name=?", (seq, key))
    candidate = f"{prefix}{day}{seq:06d}"
    while con.execute("SELECT 1 FROM orders WHERE order_no=?", (candidate,)).fetchone():
        seq += 1
        con.execute("UPDATE counters SET value=? WHERE name=?", (seq, key))
        candidate = f"{prefix}{day}{seq:06d}"
    return candidate


def create_central_order(db_path: str | Path, payload: dict[str, Any], prefix: str = "C") -> dict[str, Any]:
    """在中心库开一张订单（由队列 worker 串行调用）。"""
    customer_name = _text(payload.get("customer_name"))
    if not customer_name:
        raise OrderValidationError("请填写客户名称。")
    items = _normalize_order_items(payload.get("items"))
    explicit_no = _text(payload.get("order_no"))
    contact = _text(payload.get("contact"))
    remark = _text(payload.get("remark"))
    status = _text(payload.get("status")) or "已确认"

    con = connect(db_path, autocommit=True)
    try:
        con.execute("BEGIN IMMEDIATE")
        try:
            if explicit_no:
                if con.execute("SELECT 1 FROM orders WHERE order_no=?", (explicit_no,)).fetchone():
                    raise OrderNoConflictError(
                        f"中心单号「{explicit_no}」已存在（更早入库），请更换单号或留空由系统生成。"
                    )
                order_no = explicit_no
            else:
                order_no = _next_central_order_no(con, prefix)

            total = round(sum(it["amount"] for it in items), 2)
            ts = now_text()
            cur = con.execute(
                """INSERT INTO orders(
                       order_no, store_code, store_name, original_order_no, source, status,
                       customer_name, contact, remark, total_amount, item_count, occurred_at,
                       batch_id, created_at)
                   VALUES (?, NULL, '中心', NULL, 'central', ?, ?, ?, ?, ?, ?, '', NULL, ?)""",
                (order_no, status, customer_name, contact, remark, total, len(items), ts),
            )
            order_id = int(cur.lastrowid)
            for idx, it in enumerate(items, start=1):
                con.execute(
                    """INSERT INTO order_items(
                           order_id, line_no, sku, product_name, quantity, unit_price, amount, created_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    (order_id, idx, it["sku"], it["product_name"], it["quantity"],
                     it["unit_price"], it["amount"], ts),
                )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        return {
            "order_id": order_id,
            "order_no": order_no,
            "total_amount": total,
            "item_count": len(items),
        }
    finally:
        con.close()


def handle_create_order(db_path: str | Path, payload: dict[str, Any], job: sqlite3.Row | None = None,
                        prefix: str = "C") -> dict[str, Any]:
    return create_central_order(db_path, payload, prefix=prefix)


# ---------------------------------------------------------------- 查询

def lookup_mapping(db_path: str | Path, store_code: str, original_no: str) -> sqlite3.Row | None:
    con = connect(db_path)
    try:
        return con.execute(
            """SELECT m.id AS mapping_id, m.batch_id, m.store_code, m.store_name AS mapping_store_name,
                      m.original_order_no, m.central_order_no, m.renumbered, m.created_at AS mapped_at,
                      o.id AS order_id, o.order_no, o.status AS order_status, o.customer_name,
                      o.contact, o.remark, o.total_amount, o.item_count, o.created_at AS ingested_at,
                      o.occurred_at, o.source, b.filename AS batch_filename
               FROM number_mappings m
               JOIN orders o ON o.id = m.order_id
               LEFT JOIN merge_batches b ON b.id = m.batch_id
               WHERE m.store_code=? AND m.original_order_no=?""",
            (store_code.strip(), original_no.strip()),
        ).fetchone()
    finally:
        con.close()


def get_order_detail(db_path: str | Path, order_id: int) -> tuple[sqlite3.Row | None, list[sqlite3.Row], sqlite3.Row | None]:
    con = connect(db_path)
    try:
        order = con.execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()
        if order is None:
            return None, [], None
        items = con.execute(
            "SELECT * FROM order_items WHERE order_id=? ORDER BY line_no, id", (order_id,)
        ).fetchall()
        mapping = con.execute(
            "SELECT * FROM number_mappings WHERE order_id=?", (order_id,)
        ).fetchone()
        return order, items, mapping
    finally:
        con.close()

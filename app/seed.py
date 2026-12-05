"""首次启动时写入中心演示订单，制造与 samples/branch_store_01/02.db 的重号场景。"""
from __future__ import annotations

from pathlib import Path

from .db import connect, now_text


def seed_demo_central(db_path: str | Path) -> None:
    con = connect(db_path, autocommit=True)
    try:
        count = con.execute("SELECT COUNT(*) AS c FROM orders WHERE source='central'").fetchone()["c"]
        if count > 0:
            return
        ts = now_text()
        con.execute(
            "INSERT OR IGNORE INTO stores(store_code, store_name, created_at) VALUES ('CENTER', '中心库', ?)",
            (ts,),
        )
        con.execute("BEGIN IMMEDIATE")
        try:
            demo_orders = [
                {
                    "order_no": "SO-1001", "customer": "王磊", "contact": "13800001001",
                    "remark": "中心演示单（入库在先）", "items": [
                        ("L1", "SKU-1007", "伊利纯牛奶 250ml*12", 1, 52.0),
                        ("L2", "SKU-1003", "可口可乐 330ml 罐装", 2, 3.5),
                    ],
                },
                {
                    "order_no": "SO-1002", "customer": "李娜", "contact": "13900001002",
                    "remark": "中心演示单（入库在先）", "items": [
                        ("L1", "SKU-1002", "康师傅红烧牛肉面 五连包", 1, 12.5),
                        ("L2", "SKU-1006", "维达抽纸 3包装", 1, 15.9),
                    ],
                },
            ]
            for o in demo_orders:
                total = round(sum(q * p for _, _, _, q, p in o["items"]), 2)
                cur = con.execute(
                    """INSERT INTO orders(
                           order_no, store_code, store_name, original_order_no, source, status,
                           customer_name, contact, remark, total_amount, item_count,
                           occurred_at, batch_id, created_at)
                       VALUES (?, NULL, '中心', NULL, 'central', '已确认', ?, ?, ?, ?, ?,
                               '2026-09-01 08:30:00', NULL, ?)""",
                    (o["order_no"], o["customer"], o["contact"], o["remark"], total,
                     len(o["items"]), ts),
                )
                oid = cur.lastrowid
                for line_no, (_, sku, name, qty, price) in enumerate(o["items"], start=1):
                    con.execute(
                        """INSERT INTO order_items(
                               order_id, line_no, sku, product_name, quantity, unit_price, amount, created_at)
                           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                        (oid, line_no, sku, name, qty, price, round(qty * price, 2), ts),
                    )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
    finally:
        con.close()

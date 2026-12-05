"""生成“门店停用独立 SQLite 订单库”场景下的演示分库。

每个分库文件只含两张用户表：orders（订单）与 order_items（明细），
schema 刻意使用门店侧常见的列名风格，用于演示列名兼容映射。

也供 scripts/make_samples.py 与 scripts/selftest.py 复用。
"""
from __future__ import annotations

import random
import sqlite3
from pathlib import Path
from typing import Any

PRODUCTS = [
    ("SKU-1001", "农夫山泉 饮用天然水 550ml", 2.0),
    ("SKU-1002", "康师傅红烧牛肉面 五连包", 12.5),
    ("SKU-1003", "可口可乐 330ml 罐装", 3.5),
    ("SKU-1004", "奥利奥夹心饼干 116g", 8.8),
    ("SKU-1005", "蓝月亮洗衣液 2kg", 39.9),
    ("SKU-1006", "维达抽纸 3包装", 15.9),
    ("SKU-1007", "伊利纯牛奶 250ml*12", 52.0),
    ("SKU-1008", "徐福记沙琪玛 526g", 19.9),
]

CUSTOMERS = ["王磊", "李娜", "张敏", "陈杰", "刘洋", "赵静", "黄强", "周婷", "吴昊", "郑爽"]


def _connect(path: str | Path) -> sqlite3.Connection:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(path))
    con.execute(
        """CREATE TABLE orders (
               order_no      TEXT PRIMARY KEY,
               store_code    TEXT,
               store_name    TEXT,
               customer_name TEXT,
               contact       TEXT,
               total_amount  REAL,
               status        TEXT,
               order_time    TEXT,
               remark        TEXT
           )"""
    )
    con.execute(
        """CREATE TABLE order_items (
               id           INTEGER PRIMARY KEY,
               order_no     TEXT,
               line_no      INTEGER,
               sku          TEXT,
               product_name TEXT,
               quantity     REAL,
               unit_price   REAL,
               amount       REAL
           )"""
    )
    return con


def write_branch(
    path: str | Path,
    *,
    store_code: str,
    store_name: str,
    orders: list[dict[str, Any]],
    items: list[dict[str, Any]],
) -> Path:
    """按给定订单/明细行写分库（orders 与 order_items 为仅有的两张用户表）。"""
    p = Path(path)
    if p.exists():
        p.unlink()
    con = _connect(p)
    try:
        for o in orders:
            con.execute(
                """INSERT INTO orders(
                       order_no, store_code, store_name, customer_name, contact,
                       total_amount, status, order_time, remark)
                   VALUES (?,?,?,?,?,?,?,?,?)""",
                (
                    o["order_no"], store_code, store_name,
                    o.get("customer_name", ""), o.get("contact", ""),
                    o.get("total_amount", 0.0), o.get("status", "已完成"),
                    o.get("order_time", ""), o.get("remark", ""),
                ),
            )
        for idx, it in enumerate(items, start=1):
            qty = float(it.get("quantity", 1))
            price = float(it.get("unit_price", 0))
            amount = float(it.get("amount") or round(qty * price, 2))
            con.execute(
                """INSERT INTO order_items(
                       id, order_no, line_no, sku, product_name, quantity, unit_price, amount)
                   VALUES (?,?,?,?,?,?,?,?)""",
                (
                    it.get("id", idx), it["order_no"], it.get("line_no", idx),
                    it.get("sku", ""), it.get("product_name", ""),
                    qty, price, amount,
                ),
            )
        con.commit()
    finally:
        con.close()
    return p


def _random_order(rng: random.Random, order_no: str, store_code: str, store_name: str,
                  day: str, seq: int) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    n_lines = rng.randint(1, 3)
    chosen = rng.sample(PRODUCTS, n_lines)
    items: list[dict[str, Any]] = []
    total = 0.0
    for line_no, (sku, name, price) in enumerate(chosen, start=1):
        qty = rng.randint(1, 4)
        amount = round(qty * price, 2)
        total += amount
        items.append(
            {
                "order_no": order_no, "line_no": line_no, "sku": sku,
                "product_name": name, "quantity": qty, "unit_price": price, "amount": amount,
            }
        )
    hour = rng.randint(8, 21)
    minute = rng.randint(0, 59)
    return (
        {
            "order_no": order_no,
            "customer_name": rng.choice(CUSTOMERS),
            "contact": f"1{rng.choice(['38','39','58','88'])}{rng.randint(10**8, 10**9 - 1)}",
            "total_amount": round(total, 2),
            "status": rng.choice(["已完成", "已完成", "已完成", "已退款"]),
            "order_time": f"{day} {hour:02d}:{minute:02d}:{rng.randint(0, 59):02d}",
            "remark": rng.choice(["", "", "会员订单", "自提", "外卖"]),
        },
        items,
    )


def write_demo_store_01(path: str | Path) -> Path:
    """ST01 城南旗舰店：含与中心演示单重号的 SO-1001。"""
    rng = random.Random(20261201)
    store_code, store_name = "ST01", "城南旗舰店"
    orders: list[dict[str, Any]] = []
    items: list[dict[str, Any]] = []

    # 重号旧单：与中心种子订单 SO-1001 同号，合库时应换号为 SO-1001-ST01
    orders.append(
        {
            "order_no": "SO-1001", "customer_name": "王磊", "contact": "13800001001",
            "total_amount": 326.0, "status": "已完成",
            "order_time": "2026-09-01 10:12:31", "remark": "门店停用前导出",
        }
    )
    items.extend(
        [
            {"order_no": "SO-1001", "line_no": 1, "sku": "SKU-1007", "product_name": "伊利纯牛奶 250ml*12",
             "quantity": 2, "unit_price": 52.0, "amount": 104.0},
            {"order_no": "SO-1001", "line_no": 2, "sku": "SKU-1003", "product_name": "可口可乐 330ml 罐装",
             "quantity": 6, "unit_price": 3.5, "amount": 21.0},
            {"order_no": "SO-1001", "line_no": 3, "sku": "SKU-1005", "product_name": "蓝月亮洗衣液 2kg",
             "quantity": 1, "unit_price": 39.9, "amount": 39.9},
        ]
    )

    for i in range(1, 21):
        day = f"2026-{rng.randint(9, 11):02d}-{rng.randint(1, 28):02d}"
        no = f"ST01-{day[2:].replace('-', '')}-{i:04d}"
        o, its = _random_order(rng, no, store_code, store_name, day, i)
        orders.append(o)
        items.extend(its)
    return write_branch(path, store_code=store_code, store_name=store_name, orders=orders, items=items)


def write_demo_store_02(path: str | Path) -> Path:
    """ST02 城北万达店：含与中心演示单重号的 SO-1002。"""
    rng = random.Random(20261202)
    store_code, store_name = "ST02", "城北万达店"
    orders: list[dict[str, Any]] = []
    items: list[dict[str, Any]] = []

    orders.append(
        {
            "order_no": "SO-1002", "customer_name": "李娜", "contact": "13900001002",
            "total_amount": 156.8, "status": "已完成",
            "order_time": "2026-09-02 15:40:09", "remark": "收银机历史库",
        }
    )
    items.extend(
        [
            {"order_no": "SO-1002", "line_no": 1, "sku": "SKU-1002", "product_name": "康师傅红烧牛肉面 五连包",
             "quantity": 2, "unit_price": 12.5, "amount": 25.0},
            {"order_no": "SO-1002", "line_no": 2, "sku": "SKU-1004", "product_name": "奥利奥夹心饼干 116g",
             "quantity": 4, "unit_price": 8.8, "amount": 35.2},
            {"order_no": "SO-1002", "line_no": 3, "sku": "SKU-1006", "product_name": "维达抽纸 3包装",
             "quantity": 6, "unit_price": 15.9, "amount": 95.6},
        ]
    )

    for i in range(1, 16):
        day = f"2026-{rng.randint(9, 11):02d}-{rng.randint(1, 28):02d}"
        no = f"ST02-{day[2:].replace('-', '')}-{i:04d}"
        o, its = _random_order(rng, no, store_code, store_name, day, i)
        orders.append(o)
        items.extend(its)
    return write_branch(path, store_code=store_code, store_name=store_name, orders=orders, items=items)


def write_demo_orphan_bad(path: str | Path) -> Path:
    """ST03 东郊便民店：制造孤儿明细（明细引用不存在的原单），合库必须整体失败。"""
    store_code, store_name = "ST03", "东郊便民店"
    orders = [
        {"order_no": "ST03-0001", "customer_name": "张敏", "total_amount": 42.0,
         "status": "已完成", "order_time": "2026-10-01 09:00:00"},
        {"order_no": "ST03-0002", "customer_name": "陈杰", "total_amount": 88.8,
         "status": "已完成", "order_time": "2026-10-02 11:20:00"},
        {"order_no": "ST03-0003", "customer_name": "刘洋", "total_amount": 19.9,
         "status": "已完成", "order_time": "2026-10-03 18:05:00"},
    ]
    items = [
        {"order_no": "ST03-0001", "line_no": 1, "sku": "SKU-1001", "product_name": "农夫山泉 550ml",
         "quantity": 6, "unit_price": 2.0, "amount": 12.0},
        {"order_no": "ST03-0001", "line_no": 2, "sku": "SKU-1003", "product_name": "可口可乐 330ml",
         "quantity": 10, "unit_price": 3.0, "amount": 30.0},
        {"order_no": "ST03-0002", "line_no": 1, "sku": "SKU-1008", "product_name": "徐福记沙琪玛 526g",
         "quantity": 2, "unit_price": 19.9, "amount": 39.8},
        {"order_no": "ST03-0002", "line_no": 2, "sku": "SKU-1007", "product_name": "伊利纯牛奶 12 盒",
         "quantity": 1, "unit_price": 49.0, "amount": 49.0},
        {"order_no": "ST03-0003", "line_no": 1, "sku": "SKU-1004", "product_name": "奥利奥夹心饼干",
         "quantity": 1, "unit_price": 19.9, "amount": 19.9},
        # —— 孤儿明细：原单号在 orders 表中不存在 ——
        {"order_no": "ST03-GHOST-9", "line_no": 1, "sku": "SKU-1002", "product_name": "康师傅红烧牛肉面",
         "quantity": 3, "unit_price": 12.5, "amount": 37.5},
        {"order_no": "ST03-GHOST-9", "line_no": 2, "sku": "SKU-1001", "product_name": "农夫山泉 550ml",
         "quantity": 2, "unit_price": 2.0, "amount": 4.0},
    ]
    return write_branch(path, store_code=store_code, store_name=store_name, orders=orders, items=items)


def write_stress_branch(path: str | Path, store_code: str, order_count: int = 20000,
                        items_per_order: int = 2) -> Path:
    """生成大分库用于并发/排队自测（真实工作量，不注入人为延迟）。"""
    rng = random.Random(424242)
    store_name = f"压测门店-{store_code}"
    orders: list[dict[str, Any]] = []
    items: list[dict[str, Any]] = []
    for i in range(1, order_count + 1):
        no = f"{store_code}-BATCH-{i:07d}"
        orders.append(
            {
                "order_no": no,
                "customer_name": rng.choice(CUSTOMERS),
                "total_amount": round(items_per_order * 20.0 * rng.randint(1, 5), 2),
                "status": "已完成",
                "order_time": f"2026-11-{rng.randint(1, 28):02d} {rng.randint(8, 21):02d}:00:00",
            }
        )
        for line_no in range(1, items_per_order + 1):
            sku, name, price = rng.choice(PRODUCTS)
            qty = rng.randint(1, 3)
            items.append(
                {
                    "order_no": no, "line_no": line_no, "sku": sku, "product_name": name,
                    "quantity": qty, "unit_price": price, "amount": round(qty * price, 2),
                }
            )
    return write_branch(path, store_code=store_code, store_name=store_name, orders=orders, items=items)


def write_simple_branch(
    path: str | Path,
    *,
    store_code: str,
    store_name: str,
    order_nos: list[str],
    products_per_order: int = 1,
) -> Path:
    """自测用：给定原单号列表，每单挂若干明细。"""
    orders: list[dict[str, Any]] = []
    items: list[dict[str, Any]] = []
    for i, no in enumerate(order_nos, start=1):
        orders.append(
            {
                "order_no": no,
                "customer_name": f"客户{i:04d}",
                "contact": f"139{i:08d}",
                "total_amount": 0.0,
                "status": "已完成",
                "order_time": "2026-12-01 09:00:00",
            }
        )
        total = 0.0
        for line_no in range(1, products_per_order + 1):
            sku, name, price = PRODUCTS[(i + line_no) % len(PRODUCTS)]
            qty = line_no
            amount = round(qty * price, 2)
            total += amount
            items.append(
                {
                    "order_no": no, "line_no": line_no, "sku": sku, "product_name": name,
                    "quantity": qty, "unit_price": price, "amount": amount,
                }
            )
        orders[-1]["total_amount"] = round(total, 2)
    return write_branch(path, store_code=store_code, store_name=store_name, orders=orders, items=items)

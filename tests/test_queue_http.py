"""中心开单 Web 流程、队列串行与等待时长、并发任务、单号冲突失败测试。"""
from __future__ import annotations

import threading

from app.db import connect


def _post_order(client, *, order_no="", customer="测试客户", items=None):
    items = items or [("商品A", "SKU-A", "1", "10.00")]
    data = {"order_no": order_no, "customer_name": customer, "contact": "13800000000", "remark": ""}
    names, skus, qtys, prices = [], [], [], []
    for name, sku, qty, price in items:
        names.append(name); skus.append(sku); qtys.append(qty); prices.append(price)
    data["item_product_name"] = names
    data["item_sku"] = skus
    data["item_quantity"] = qtys
    data["item_unit_price"] = prices
    return client.post("/orders", data=data)


def test_order_form_creates_job_and_order_after_drain(client, app):
    resp = _post_order(client, customer="网页下单客户",
                       items=[("矿泉水", "S1", "3", "2.00"), ("面包", "S2", "1", "8.50")])
    assert resp.status_code == 302
    uuid = resp.headers["Location"].rstrip("/").split("/jobs/")[1]

    # drain 前任务排队
    job = client.get(f"/jobs/{uuid}/status").get_json()["job"]
    assert job["status"] == "queued"

    app.queue.drain()

    job = client.get(f"/jobs/{uuid}/status").get_json()["job"]
    assert job["status"] == "succeeded", job["error"]
    assert job["total_wait_ms"] >= 0
    result = job["result_obj"]
    assert result["item_count"] == 2
    assert result["total_amount"] == 14.5
    assert result["order_no"].startswith("C")

    page = client.get(f"/orders/{result['order_id']}")
    assert page.status_code == 200
    assert "网页下单客户" in page.get_data(as_text=True)
    assert "矿泉水" in page.get_data(as_text=True)


def test_auto_order_numbers_are_unique_and_sequential(client, app, paths):
    _, db_path, _ = paths
    uuids = []
    for i in range(10):
        resp = _post_order(client, customer=f"客户{i}")
        uuids.append(resp.headers["Location"].rstrip("/").split("/jobs/")[1])
    processed = app.queue.drain()
    assert processed == 10

    nos = []
    for u in uuids:
        job = client.get(f"/jobs/{u}/status").get_json()["job"]
        assert job["status"] == "succeeded", job["error"]
        nos.append(job["result_obj"]["order_no"])
    assert len(set(nos)) == 10
    assert all(n.startswith("C") for n in nos)

    con = connect(db_path)
    try:
        assert con.execute("SELECT COUNT(*) c FROM orders WHERE source='central'").fetchone()["c"] == 10
    finally:
        con.close()


def test_explicit_duplicate_order_no_fails_job_without_partial_write(client, app, paths):
    _, db_path, _ = paths
    r1 = _post_order(client, order_no="FIXED-NO", customer="第一个")
    u1 = r1.headers["Location"].rstrip("/").split("/jobs/")[1]
    r2 = _post_order(client, order_no="FIXED-NO", customer="第二个")
    u2 = r2.headers["Location"].rstrip("/").split("/jobs/")[1]
    app.queue.drain()

    j1 = client.get(f"/jobs/{u1}/status").get_json()["job"]
    j2 = client.get(f"/jobs/{u2}/status").get_json()["job"]
    assert j1["status"] == "succeeded"
    assert j2["status"] == "failed"
    assert "已存在" in j2["error"]

    con = connect(db_path)
    try:
        rows = con.execute("SELECT id, customer_name FROM orders WHERE order_no='FIXED-NO'").fetchall()
        assert len(rows) == 1
        assert rows[0]["customer_name"] == "第一个"
        # 失败单的明细不存在（事务回滚）
        assert con.execute(
            "SELECT COUNT(*) c FROM order_items i JOIN orders o ON o.id=i.order_id WHERE o.order_no='FIXED-NO'"
        ).fetchone()["c"] == 1  # 仅第一张单的一条明细
    finally:
        con.close()


def test_concurrent_enqueue_then_serial_drain_all_succeed(app, paths):
    """多线程同时提交开单任务（模拟并发开单），单 worker 串行处理，全部成功。"""
    _, db_path, _ = paths
    errors: list[Exception] = []
    uuids: list[str] = []
    lock = threading.Lock()

    def submit(i: int) -> None:
        try:
            job = app.queue.enqueue(
                "create_order",
                {"customer_name": f"并发客户{i}", "items": [
                    {"product_name": f"商品{i}", "sku": f"P{i}", "quantity": 1, "unit_price": 1.0}]},
            )
            with lock:
                uuids.append(job["job_uuid"])
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=submit, args=(i,)) for i in range(24)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors

    processed = app.queue.drain()
    assert processed == 24

    con = connect(db_path)
    try:
        ok = con.execute("SELECT COUNT(*) c FROM jobs WHERE kind='create_order' AND status='succeeded'").fetchone()["c"]
        failed = con.execute("SELECT COUNT(*) c FROM jobs WHERE status='failed'").fetchone()["c"]
        orders = con.execute("SELECT COUNT(*) c FROM orders").fetchone()["c"]
        waits = [r["total_wait_ms"] for r in con.execute(
            "SELECT total_wait_ms FROM jobs WHERE kind='create_order'").fetchall()]
    finally:
        con.close()
    assert ok == 24 and failed == 0 and orders == 24
    assert all(w >= 0 for w in waits)


def test_health_and_queue_api(client):
    resp = client.get("/api/health")
    assert resp.status_code == 200
    data = resp.get_json()
    assert data["ok"] is True
    assert data["worker_alive"] is False  # 测试夹具关闭了后台线程

    q = client.get("/api/queue").get_json()
    assert "counts" in q and q["worker_alive"] is False


def test_lookup_api_requires_params(client):
    assert client.get("/api/lookup").status_code == 400
    assert client.get("/api/lookup?store_code=ST-X").status_code == 400
    assert client.get("/api/lookup?store_code=ST-X&original_no=NOPE").status_code == 404


def test_404_page(client):
    resp = client.get("/orders/99999")
    assert resp.status_code == 404
    assert "不存在" in resp.get_data(as_text=True)

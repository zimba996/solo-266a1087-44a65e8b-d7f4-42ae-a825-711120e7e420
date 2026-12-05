"""合库核心规则测试：换号、明细跟随、孤儿回滚、重传幂等、额外表拒绝。"""
from __future__ import annotations

import sqlite3

from app.db import connect
from app.samplegen import write_demo_orphan_bad
from app.services import create_central_order, find_batch_by_file
from tests.conftest import batch_status, run_queue, upload_branch


def _counts(db_path):
    con = connect(db_path)
    try:
        return {
            "orders": con.execute("SELECT COUNT(*) c FROM orders").fetchone()["c"],
            "items": con.execute("SELECT COUNT(*) c FROM order_items").fetchone()["c"],
            "mappings": con.execute("SELECT COUNT(*) c FROM number_mappings").fetchone()["c"],
            "batches": con.execute("SELECT COUNT(*) c FROM merge_batches").fetchone()["c"],
            "ok_batches": con.execute("SELECT COUNT(*) c FROM merge_batches WHERE status='succeeded'").fetchone()["c"],
            "failed_batches": con.execute("SELECT COUNT(*) c FROM merge_batches WHERE status='failed'").fetchone()["c"],
        }
    finally:
        con.close()


def test_merge_without_conflict_keeps_original_numbers(client, app, paths, branch_file):
    _, db_path, _ = paths
    path = branch_file("good.db", order_nos=["OLD-1", "OLD-2"], products_per_order=2)

    batch_id, _ = upload_branch(client, path, store_code="ST-A")
    run_queue(app)

    batch = batch_status(client, batch_id)
    assert batch["status"] == "succeeded", batch["message"]
    assert batch["inserted_orders"] == 2
    assert batch["inserted_items"] == 4
    assert batch["renumbered"] == 0
    assert batch["mappings_count"] == 2

    # 对照中保留原号；API 可按门店 + 原单号查到
    for no in ("OLD-1", "OLD-2"):
        resp = client.get(f"/api/lookup?store_code=ST-A&original_no={no}")
        assert resp.status_code == 200
        data = resp.get_json()
        assert data["found"] is True
        assert data["mapping"]["central_order_no"] == no
        assert data["mapping"]["renumbered"] == 0

    # 明细确实随原单迁入（每单 2 行）
    con = connect(db_path)
    try:
        row = con.execute(
            "SELECT o.order_no, COUNT(i.id) c FROM orders o "
            "JOIN order_items i ON i.order_id=o.id WHERE o.store_code='ST-A' GROUP BY o.id"
        ).fetchall()
        assert sorted((r["order_no"], r["c"]) for r in row) == [("OLD-1", 2), ("OLD-2", 2)]
    finally:
        con.close()

    # 客服查单页面渲染 200 且含商品名
    page = client.get("/lookup?store_code=ST-A&original_no=OLD-1")
    assert page.status_code == 200
    assert "可口可乐" in page.get_data(as_text=True) or "SKU" in page.get_data(as_text=True)


def test_conflict_uses_ingestion_order_and_renumbers_late_old_order(client, app, paths, branch_file):
    _, db_path, _ = paths

    # 中心先入库两张重号单：一张走服务层，一张走网页表单 + 队列
    create_central_order(
        db_path,
        {"order_no": "DUP-1", "customer_name": "中心客户甲",
         "items": [{"product_name": "中心专属商品", "quantity": 1, "unit_price": 9.9}]},
        prefix="C",
    )
    resp = client.post(
        "/orders",
        data={
            "order_no": "DUP-2", "customer_name": "网页中心客户",
            "item_product_name": ["网页商品"], "item_sku": ["W-1"],
            "item_quantity": ["2"], "item_unit_price": ["10"],
        },
    )
    assert resp.status_code == 302
    uuid = resp.headers["Location"].rstrip("/").split("/jobs/")[1]
    run_queue(app)
    job = client.get(f"/jobs/{uuid}/status").get_json()["job"]
    assert job["status"] == "succeeded", job["error"]

    # 门店分库含 DUP-1 / DUP-2（与中心重号）以及不重号的 ONLY-3
    path = branch_file("conflict.db", order_nos=["DUP-1", "DUP-2", "ONLY-3"], products_per_order=1)
    batch_id, _ = upload_branch(client, path, store_code="ST-B")
    run_queue(app)
    batch = batch_status(client, batch_id)
    assert batch["status"] == "succeeded", batch["message"]
    assert batch["renumbered"] == 2
    assert batch["inserted_orders"] == 3

    con = connect(db_path)
    try:
        # 中心在先的 DUP-1/DUP-2 原号保持不变，且仍是中心单、明细未被覆盖
        central = con.execute("SELECT id, source FROM orders WHERE order_no IN ('DUP-1','DUP-2') ORDER BY order_no").fetchall()
        assert [(r["order_no"] if False else r["source"]) for r in central] == ["central", "central"]
        central_items = con.execute(
            "SELECT o.order_no, i.product_name FROM orders o JOIN order_items i ON i.order_id=o.id "
            "WHERE o.order_no IN ('DUP-1','DUP-2') ORDER BY o.order_no"
        ).fetchall()
        assert {r["product_name"] for r in central_items} == {"中心专属商品", "网页商品"}

        # 旧单换号为 原号-门店编码，且可通过对照找回
        maps = {
            r["original_order_no"]: r
            for r in con.execute("SELECT * FROM number_mappings WHERE store_code='ST-B'")
        }
        assert maps["DUP-1"]["central_order_no"] == "DUP-1-ST-B"
        assert maps["DUP-1"]["renumbered"] == 1
        assert maps["DUP-2"]["central_order_no"] == "DUP-2-ST-B"
        assert maps["ONLY-3"]["central_order_no"] == "ONLY-3"
        assert maps["ONLY-3"]["renumbered"] == 0

        # 换号后的旧单明细跟着迁入
        moved = con.execute(
            "SELECT i.product_name FROM number_mappings m "
            "JOIN orders o ON o.id=m.order_id JOIN order_items i ON i.order_id=o.id "
            "WHERE m.store_code='ST-B' AND m.original_order_no='DUP-1'"
        ).fetchall()
        assert len(moved) == 1
    finally:
        con.close()

    got = client.get("/api/lookup?store_code=ST-B&original_no=DUP-1")
    assert got.status_code == 200
    assert got.get_json()["mapping"]["central_order_no"] == "DUP-1-ST-B"


def test_orphan_detail_fails_batch_and_rolls_back_everything(client, app, paths, tmp_path):
    _, db_path, _ = paths
    before = _counts(db_path)

    bad = write_demo_orphan_bad(tmp_path / "bad_orphan.db")
    batch_id, _ = upload_branch(client, bad, store_code="ST03", store_name="东郊便民店")
    run_queue(app)

    batch = batch_status(client, batch_id)
    assert batch["status"] == "failed"
    assert batch["error_kind"] == "orphan_detail"
    assert "找不到原单" in batch["message"]

    after = _counts(db_path)
    # 订单、明细、对照三类数据与合库前完全一致
    assert after["orders"] == before["orders"]
    assert after["items"] == before["items"]
    assert after["mappings"] == before["mappings"]
    # 失败批次自身的状态记录保留
    assert after["failed_batches"] == 1

    con = connect(db_path)
    try:
        assert con.execute("SELECT COUNT(*) c FROM orders WHERE store_code='ST03'").fetchone()["c"] == 0
        assert con.execute("SELECT COUNT(*) c FROM number_mappings WHERE store_code='ST03'").fetchone()["c"] == 0
        # 不存在任何孤儿明细（外键 + 回滚双重保证）
        assert con.execute(
            "SELECT COUNT(*) c FROM order_items i LEFT JOIN orders o ON o.id=i.order_id WHERE o.id IS NULL"
        ).fetchone()["c"] == 0
    finally:
        con.close()

    resp = client.get("/api/lookup?store_code=ST03&original_no=ST03-0001")
    assert resp.status_code == 404
    page = client.get("/lookup?store_code=ST03&original_no=ST03-0001")
    assert "未找到" in page.get_data(as_text=True)


def test_reupload_same_file_same_store_returns_first_mapping(client, app, paths, branch_file):
    _, db_path, _ = paths
    path = branch_file("reup.db", order_nos=["R-1", "R-2", "R-3"], products_per_order=2)

    bid1, _loc1 = upload_branch(client, path, store_code="ST-R")
    run_queue(app)
    assert batch_status(client, bid1)["status"] == "succeeded"

    first = client.get("/api/lookup?store_code=ST-R&original_no=R-1").get_json()["mapping"]
    assert first["central_order_no"] == "R-1"

    # 第二次上传同一文件、同一门店
    with open(path, "rb") as fh:
        resp = client.post(
            "/merge/upload",
            data={"store_code": "ST-R", "store_name": "复测店",
                  "branch_file": (fh, "reup.db")},
            content_type="multipart/form-data",
        )
    assert resp.status_code == 302
    assert f"/batches/{bid1}" in resp.headers["Location"]
    assert "reused=1" in resp.headers["Location"]

    run_queue(app)  # 第二次不应产生任务；drain 仅为保险
    landing = client.get(resp.headers["Location"])
    assert landing.status_code == 200
    assert "首次" in landing.get_data(as_text=True)

    con = connect(db_path)
    try:
        assert con.execute(
            "SELECT COUNT(*) c FROM merge_batches WHERE store_code='ST-R'"
        ).fetchone()["c"] == 1
        assert con.execute(
            "SELECT COUNT(*) c FROM number_mappings WHERE store_code='ST-R'"
        ).fetchone()["c"] == 3
        again = con.execute(
            "SELECT central_order_no FROM number_mappings WHERE store_code='ST-R' AND original_order_no='R-1'"
        ).fetchone()["central_order_no"]
        assert again == first["central_order_no"] == "R-1"
        assert con.execute("SELECT COUNT(*) c FROM orders WHERE store_code='ST-R'").fetchone()["c"] == 3
    finally:
        con.close()


def test_same_file_under_different_store_is_a_new_batch(client, app, paths, branch_file):
    path = branch_file("shared.db", order_nos=["S-1"])
    b1, _ = upload_branch(client, path, store_code="ST-X")
    b2, _ = upload_branch(client, path, store_code="ST-Y")
    assert b1 != b2
    run_queue(app)
    assert batch_status(client, b1)["status"] == "succeeded"
    assert batch_status(client, b2)["status"] == "succeeded"
    assert client.get("/api/lookup?store_code=ST-X&original_no=S-1").status_code == 200
    assert client.get("/api/lookup?store_code=ST-Y&original_no=S-1").status_code == 200


def test_extra_table_in_branch_is_rejected(client, app, paths, branch_file, tmp_path):
    path = branch_file("extra.db", order_nos=["E-1"])
    # 往分库里私加第三张表，违反“只含两张表”的约束
    con = sqlite3.connect(str(path))
    try:
        con.execute("CREATE TABLE secret_extra (id INTEGER PRIMARY KEY, note TEXT)")
        con.execute("INSERT INTO secret_extra(note) VALUES ('x')")
        con.commit()
    finally:
        con.close()

    _, db_path, _ = paths
    before = _counts(db_path)
    bid, _ = upload_branch(client, path, store_code="ST-E")
    run_queue(app)
    batch = batch_status(client, bid)
    assert batch["status"] == "failed"
    assert batch["error_kind"] == "schema"
    after = _counts(db_path)
    assert after["mappings"] == before["mappings"] == 0
    assert after["orders"] == before["orders"]


def test_non_sqlite_file_rejected(client, app, paths, tmp_path):
    _, db_path, _ = paths
    junk = tmp_path / "notadb.db"
    junk.write_bytes(b"this is definitely not a sqlite database" * 4)
    before = _counts(db_path)
    bid, _ = upload_branch(client, junk, store_code="ST-J")
    run_queue(app)
    batch = batch_status(client, bid)
    assert batch["status"] == "failed"
    assert batch["error_kind"] == "schema"
    after = _counts(db_path)
    assert after["orders"] == before["orders"] == 0
    assert after["mappings"] == before["mappings"] == 0


def test_idempotency_hash_lookup_helper(app, paths, branch_file):
    from app.services import create_batch, sha256_file

    _, db_path, _ = paths
    path = branch_file("hash.db", order_nos=["H-1"])
    digest = sha256_file(path)
    assert find_batch_by_file(db_path, "ST-H", digest) is None
    create_batch(db_path, store_code="ST-H", store_name="", filename="hash.db",
                 file_path=path, sha256=digest, file_size=path.stat().st_size)
    hit = find_batch_by_file(db_path, "ST-H", digest)
    assert hit is not None and hit["store_code"] == "ST-H"

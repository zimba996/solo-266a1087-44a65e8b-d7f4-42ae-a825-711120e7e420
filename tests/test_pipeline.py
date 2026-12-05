"""两阶段合库流水线测试：

- 校验可乱序完成，但入库严格按批次登记顺序（id 升序）；
- 中心单先用掉原单号，随后迁入的重号旧单按原规则换号；
- 前一批失败后继续处理下一批；
- 进程重启后未终态批次恢复重跑，已入库批次的对照/统计保留；
- 慢校验（线程内 sleep 模拟）不阻塞中心开单通道。
"""
from __future__ import annotations

import time

from app.db import connect
from app.pipeline import MergePipeline
from app.samplegen import write_demo_orphan_bad, write_simple_branch
from app.services import create_batch, create_central_order
from tests.conftest import batch_status, job_status, upload_branch


def _wait_status(client, batch_id: int, *statuses: str, timeout: float = 20.0) -> dict:
    deadline = time.time() + timeout
    last = {}
    while time.time() < deadline:
        last = batch_status(client, batch_id)
        if last["status"] in statuses:
            return last
        time.sleep(0.02)
    raise AssertionError(f"batch {batch_id} did not reach {statuses}; last={last}")


def _wait_job(client, uuid_: str, timeout: float = 20.0) -> dict:
    deadline = time.time() + timeout
    last = {}
    while time.time() < deadline:
        last = job_status(client, uuid_)
        if last["status"] in ("succeeded", "failed"):
            return last
        time.sleep(0.05)
    raise AssertionError(f"job {uuid_} did not finish; last={last}")


def _post_order(client, *, order_no: str, customer: str = "流水线客户") -> str:
    resp = client.post(
        "/orders",
        data={
            "order_no": order_no,
            "customer_name": customer,
            "contact": "13800000000",
            "remark": "pipeline test",
            "item_product_name": ["流水线商品"],
            "item_sku": ["PL-1"],
            "item_quantity": ["1"],
            "item_unit_price": ["12.50"],
        },
    )
    assert resp.status_code == 302, resp.data.decode()
    return resp.headers["Location"].rstrip("/").split("/jobs/")[1]


# ---------------------------------------------------------------- 1. 乱序校验 / 顺序入库 / 同号
def test_out_of_order_validation_but_commit_in_registration_order(app, paths, tmp_path):
    _, db_path, _ = paths

    # 中心单先入库并占用原单号 SHARED（中心先用掉原单号）
    created = create_central_order(
        db_path,
        {"order_no": "SHARED", "customer_name": "中心先开单客户",
         "items": [{"product_name": "中心商品", "sku": "C-SHARED", "quantity": 1, "unit_price": 1.0}]},
    )
    assert created["order_no"] == "SHARED"

    # B1 登记更早，但校验慢（1.2s）；B2 登记更晚，校验瞬间通过
    b1_file = write_simple_branch(
        tmp_path / "b1_slow.db", store_code="ST-ORD1", store_name="顺序一号店",
        order_nos=["SHARED", "ORD1-ONLY"], products_per_order=1,
    )
    b2_file = write_simple_branch(
        tmp_path / "b2_fast.db", store_code="ST-ORD2", store_name="顺序二号店",
        order_nos=["SHARED", "ORD2-ONLY"], products_per_order=1,
    )
    b1_id = create_batch(
        db_path, store_code="ST-ORD1", store_name="顺序一号店", filename="b1_slow.db",
        file_path=b1_file, sha256="h-b1", file_size=b1_file.stat().st_size,
        validate_delay_ms=1200,
    )
    b2_id = create_batch(
        db_path, store_code="ST-ORD2", store_name="顺序二号店", filename="b2_fast.db",
        file_path=b2_file, sha256="h-b2", file_size=b2_file.stat().st_size,
    )
    assert b1_id < b2_id

    pipeline = MergePipeline(db_path, validate_workers=2)
    pipeline.start()
    try:
        pipeline.register(b1_id)
        pipeline.register(b2_id)

        # 关键现象：后登记的 B2 先通过校验，而 B1 仍在校验中
        deadline = time.time() + 5
        saw_out_of_order = False
        s1 = s2 = None
        while time.time() < deadline:
            con = connect(db_path)
            try:
                s1 = con.execute("SELECT status FROM merge_batches WHERE id=?", (b1_id,)).fetchone()["status"]
                s2 = con.execute("SELECT status FROM merge_batches WHERE id=?", (b2_id,)).fetchone()["status"]
            finally:
                con.close()
            if s2 == "validated" and s1 in ("queued", "validating"):
                saw_out_of_order = True
                break
            if s2 in ("succeeded", "failed"):
                break
            time.sleep(0.02)
        assert saw_out_of_order, f"未观察到后批先通过校验: s1={s1} s2={s2}"

        # 两批最终都成功
        for bid in (b1_id, b2_id):
            dl = time.time() + 20
            while time.time() < dl:
                con = connect(db_path)
                try:
                    row = con.execute("SELECT * FROM merge_batches WHERE id=?", (bid,)).fetchone()
                finally:
                    con.close()
                if row["status"] in ("succeeded", "failed"):
                    break
                time.sleep(0.05)
            assert row["status"] == "succeeded", row["message"]
    finally:
        pipeline.stop()

    con = connect(db_path)
    try:
        b1 = con.execute("SELECT * FROM merge_batches WHERE id=?", (b1_id,)).fetchone()
        b2 = con.execute("SELECT * FROM merge_batches WHERE id=?", (b2_id,)).fetchone()

        # 入库严格按登记顺序：B1 先提交完成，B2 有明确的“顺序等待”耗时
        assert b1["status"] == "succeeded" and b2["status"] == "succeeded"
        assert b1["finished_ms"] < b2["finished_ms"]
        assert b2["merge_wait_ms"] >= 500  # 等了 B1 的慢校验 + 入库
        assert b1["validation_ms"] >= 1100

        # 中心单 SHARED 原号保留、归属 central；两张旧单按规则换号且互不冲突
        central = con.execute(
            "SELECT source, customer_name FROM orders WHERE order_no='SHARED'"
        ).fetchone()
        assert central["source"] == "central" and central["customer_name"] == "中心先开单客户"

        m1 = con.execute(
            "SELECT central_order_no, renumbered FROM number_mappings "
            "WHERE store_code='ST-ORD1' AND original_order_no='SHARED'"
        ).fetchone()
        m2 = con.execute(
            "SELECT central_order_no, renumbered FROM number_mappings "
            "WHERE store_code='ST-ORD2' AND original_order_no='SHARED'"
        ).fetchone()
        assert m1["central_order_no"] == "SHARED-ST-ORD1" and m1["renumbered"] == 1
        assert m2["central_order_no"] == "SHARED-ST-ORD2" and m2["renumbered"] == 1

        # 不重号的旧单保留原号
        for store, no in (("ST-ORD1", "ORD1-ONLY"), ("ST-ORD2", "ORD2-ONLY")):
            m = con.execute(
                "SELECT central_order_no FROM number_mappings "
                "WHERE store_code=? AND original_order_no=?", (store, no)
            ).fetchone()
            assert m["central_order_no"] == no

        # 中心单号唯一性 / 完整性
        dup = con.execute(
            "SELECT COUNT(*) c FROM (SELECT order_no FROM orders GROUP BY order_no HAVING COUNT(*)>1)"
        ).fetchone()["c"]
        assert dup == 0
    finally:
        con.close()


# ---------------------------------------------------------------- 2. 失败续批
def test_failed_batch_does_not_block_later_batch(client, app, paths, tmp_path):
    _ = paths

    bad = write_demo_orphan_bad(tmp_path / "bad.db")
    bid_bad, _ = upload_branch(client, bad, store_code="ST-BAD", store_name="坏批门店")

    good = write_simple_branch(tmp_path / "good_after.db", store_code="ST-NEXT", store_name="后续门店",
                               order_nos=["NEXT-1", "NEXT-2"], products_per_order=1)
    bid_good, _ = upload_branch(client, good, store_code="ST-NEXT", store_name="后续门店")

    # 再登记一个好批，验证失败后流水线一路继续
    good2 = write_simple_branch(tmp_path / "good_after2.db", store_code="ST-NEXT2", store_name="再后续门店",
                                order_nos=["AFTER-FAIL-1"], products_per_order=1)
    bid_good2, _ = upload_branch(client, good2, store_code="ST-NEXT2", store_name="再后续门店")

    app.pipeline.drain()

    bad_row = batch_status(client, bid_bad)
    good_row = batch_status(client, bid_good)
    good2_row = batch_status(client, bid_good2)
    assert bad_row["status"] == "failed" and bad_row["error_kind"] == "orphan_detail"
    assert good_row["status"] == "succeeded", good_row["message"]
    assert good_row["inserted_orders"] == 2
    assert good2_row["status"] == "succeeded", good2_row["message"]

    assert client.get("/api/lookup?store_code=ST-BAD&original_no=ST03-0001").status_code == 404
    ok = client.get("/api/lookup?store_code=ST-NEXT&original_no=NEXT-1")
    assert ok.status_code == 200 and ok.get_json()["mapping"]["central_order_no"] == "NEXT-1"
    ok2 = client.get("/api/lookup?store_code=ST-NEXT2&original_no=AFTER-FAIL-1")
    assert ok2.status_code == 200


# ---------------------------------------------------------------- 3. 重启恢复
def test_restart_recovers_interrupted_batches_and_keeps_committed(client, app, paths, tmp_path):
    _, db_path, _ = paths

    # 第一批已成功入库：重启后其对照与统计必须原样保留
    keep = write_simple_branch(tmp_path / "keep.db", store_code="ST-KEEP", store_name="保留门店",
                               order_nos=["KEEP-1", "KEEP-2"], products_per_order=2)
    bid_keep, _ = upload_branch(client, keep, store_code="ST-KEEP", store_name="保留门店")
    app.pipeline.drain()
    keep_batch = batch_status(client, bid_keep)
    assert keep_batch["status"] == "succeeded"
    con = connect(db_path)
    try:
        keep_mapping = con.execute(
            "SELECT central_order_no, order_id FROM number_mappings "
            "WHERE store_code='ST-KEEP' AND original_order_no='KEEP-1'"
        ).fetchone()
        keep_stats = dict(con.execute(
            "SELECT total_orders, inserted_orders, inserted_items, mappings_count, renumbered "
            "FROM merge_batches WHERE id=?", (bid_keep,)
        ).fetchone())
        keep_order_count = con.execute("SELECT COUNT(*) c FROM orders WHERE store_code='ST-KEEP'").fetchone()["c"]
    finally:
        con.close()
    assert keep_mapping["central_order_no"] == "KEEP-1" and keep_stats["mappings_count"] == 2

    # 模拟崩溃时两个未终态批次：一个停在 merging（入库事务中断），一个停在 validating
    resume_merge_file = write_simple_branch(tmp_path / "resume_merge.db", store_code="ST-RESUME-M", store_name="中断入库店",
                                             order_nos=["RM-1"], products_per_order=1)
    bid_merge = create_batch(
        db_path, store_code="ST-RESUME-M", store_name="中断入库店", filename="resume_merge.db",
        file_path=resume_merge_file, sha256="h-rm", file_size=resume_merge_file.stat().st_size,
    )
    resume_val_file = write_simple_branch(tmp_path / "resume_val.db", store_code="ST-RESUME-V", store_name="中断校验店",
                                          order_nos=["RV-1", "RV-2"], products_per_order=1)
    bid_val = create_batch(
        db_path, store_code="ST-RESUME-V", store_name="中断校验店", filename="resume_val.db",
        file_path=resume_val_file, sha256="h-rv", file_size=resume_val_file.stat().st_size,
    )
    con = connect(db_path, autocommit=True)
    try:
        con.execute("UPDATE merge_batches SET status='merging' WHERE id=?", (bid_merge,))
        con.execute("UPDATE merge_batches SET status='validating' WHERE id=?", (bid_val,))
        con.commit()
    finally:
        con.close()

    # —— 用“原数据卷”（同一个 db_path / 同一上传文件）重建流水线，模拟进程重启 ——
    restarted = MergePipeline(db_path, validate_workers=2)
    recovered = restarted.recover_interrupted()
    assert set(recovered) >= {bid_merge, bid_val}
    con = connect(db_path)
    try:
        assert con.execute("SELECT status FROM merge_batches WHERE id=?", (bid_merge,)).fetchone()["status"] == "queued"
        assert con.execute("SELECT status FROM merge_batches WHERE id=?", (bid_val,)).fetchone()["status"] == "queued"
    finally:
        con.close()

    stats = restarted.drain()
    assert stats["committed"] >= 2
    restarted.stop()

    bm = batch_status(client, bid_merge)
    bv = batch_status(client, bid_val)
    assert bm["status"] == "succeeded" and bm["inserted_orders"] == 1, bm["message"]
    assert bv["status"] == "succeeded" and bv["inserted_orders"] == 2, bv["message"]

    # 已入库批次的原单号对照与统计不变
    con = connect(db_path)
    try:
        again_mapping = con.execute(
            "SELECT central_order_no, order_id FROM number_mappings "
            "WHERE store_code='ST-KEEP' AND original_order_no='KEEP-1'"
        ).fetchone()
        again_stats = dict(con.execute(
            "SELECT total_orders, inserted_orders, inserted_items, mappings_count, renumbered "
            "FROM merge_batches WHERE id=?", (bid_keep,)
        ).fetchone())
        again_order_count = con.execute("SELECT COUNT(*) c FROM orders WHERE store_code='ST-KEEP'").fetchone()["c"]
        # 中断后重跑没有产生重复数据
        rm_orders = con.execute("SELECT COUNT(*) c FROM orders WHERE store_code='ST-RESUME-M'").fetchone()["c"]
        rv_maps = con.execute("SELECT COUNT(*) c FROM number_mappings WHERE store_code='ST-RESUME-V'").fetchone()["c"]
        integrity = con.execute("PRAGMA integrity_check").fetchone()[0]
        dup = con.execute(
            "SELECT COUNT(*) c FROM (SELECT order_no FROM orders GROUP BY order_no HAVING COUNT(*)>1)"
        ).fetchone()["c"]
    finally:
        con.close()
    assert again_mapping["central_order_no"] == keep_mapping["central_order_no"]
    assert again_mapping["order_id"] == keep_mapping["order_id"]
    assert again_stats == keep_stats
    assert again_order_count == keep_order_count == 2
    assert rm_orders == 1 and rv_maps == 2
    assert integrity == "ok" and dup == 0

    # 再“重启”一次：没有未终态批次，恢复与 drain 均为空操作，已入库结果依旧
    third = MergePipeline(db_path)
    assert third.recover_interrupted() == []
    assert third.drain() == {"validated": 0, "committed": 0, "failed": 0}
    third.stop()


# ---------------------------------------------------------------- 4. 慢校验不挡网页开单（进程内全链路）
def test_web_order_commits_during_slow_validation(client, app, paths, monkeypatch):
    _, db_path, upload_dir = paths
    from app.config import settings as cfg_settings

    monkeypatch.setattr(cfg_settings, "demo_slow_seconds", 1.0)

    slow_file = write_simple_branch(upload_dir / "slow_web.db", store_code="ST-SLOW", store_name="慢校验店",
                                    order_nos=["SLOW-1"], products_per_order=1)
    with open(slow_file, "rb") as fh:
        resp = client.post(
            "/merge/upload",
            data={"store_code": "ST-SLOW", "store_name": "慢校验店", "slow": "1",
                  "branch_file": (fh, "slow_web.db")},
            content_type="multipart/form-data",
        )
    assert resp.status_code == 302, resp.data.decode()
    bid = int(resp.headers["Location"].rstrip("/").split("/batches/")[1].split("?")[0])

    # 启动真实后台线程（夹具默认关闭 worker）
    app.queue.start()
    app.pipeline.start()
    try:
        # 等批次进入校验中（1s 慢延迟窗口）
        row = _wait_status(client, bid, "validating", timeout=5)
        assert row["status"] == "validating"

        uuid_ = _post_order(client, order_no="WEB-FAST-1", customer="慢校验期间开单")
        job = _wait_job(client, uuid_, timeout=15)
        assert job["status"] == "succeeded", job.get("error")
        assert job["result_obj"]["order_no"] == "WEB-FAST-1"
        # 开单实际等待应远小于慢校验窗口（1s），证明未被校验阻塞
        assert job["total_wait_ms"] < 1500, job["total_wait_ms"]

        # 开单完成时批次仍未入库（校验窗口内）
        batch_now = batch_status(client, bid)
        assert batch_now["status"] in ("validating", "validated", "queued"), batch_now["status"]

        final = _wait_status(client, bid, "succeeded", "failed", timeout=20)
        assert final["status"] == "succeeded", final["message"]
    finally:
        app.pipeline.stop()
        app.queue.stop()

    con = connect(db_path)
    try:
        fast = con.execute("SELECT source FROM orders WHERE order_no='WEB-FAST-1'").fetchone()
        assert fast is not None and fast["source"] == "central"
        slow_map = con.execute(
            "SELECT central_order_no FROM number_mappings WHERE store_code='ST-SLOW' AND original_order_no='SLOW-1'"
        ).fetchone()
        assert slow_map["central_order_no"] == "SLOW-1"
    finally:
        con.close()

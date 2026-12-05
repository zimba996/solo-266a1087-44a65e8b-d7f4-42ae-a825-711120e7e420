#!/usr/bin/env python3
"""“从原网页演示慢校验时开单”的 HTTP 驱动脚本。

对一个已经用 Docker Compose（或等价 gunicorn）启动的服务，按浏览器里完全相同的
表单/接口走一遍演示路径，并打印每一步的真实时间线与断言：

  1. 打开首页，确认“模拟慢校验”勾选框与双车道队列计数；
  2. 勾选慢校验上传 samples/branch_store_01.db（ST01，含与种子单重号的 SO-1001）；
  3. 立刻在“中心开单”页提交一张订单（与网页同一表单字段），轮询任务页接口，
     打印实际等待 —— 订单应在分库校验完成前入库；
  4. 不勾慢校验再上传 branch_store_02.db（ST02），观察它先通过校验但仍按
     #批次顺序在 ST01 之后入库；
  5. 查单验证 SO-1001 -> SO-1001-ST01、SO-1002 -> SO-1002-ST02；
  6. 上传孤儿坏库 ST03 -> 失败；再上传一个好批次 ST-AFTER -> 成功（失败续批）。

本脚本只发 HTTP 请求，不依赖浏览器；人工演示时可同时打开它打印的
/batches/<id> 与 /jobs/<uuid> 页面观察实时轮询。

用法：
    docker compose up --build          # 另一个终端
    python scripts/web_demo.py
    python scripts/web_demo.py --base-url http://127.0.0.1:8000
"""
from __future__ import annotations

import argparse
import sys
import tempfile
import time
from pathlib import Path

import requests

REPO = Path(__file__).resolve().parent.parent
SAMPLES = REPO / "samples"
sys.path.insert(0, str(REPO))

from app.samplegen import write_simple_branch


def ts() -> str:
    return time.strftime("%H:%M:%S")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    args = parser.parse_args()
    base = args.base_url.rstrip("/")
    failures: list[str] = []

    def ok(name: str, cond: bool, detail: str = "") -> None:
        print(f"[{ts()}] [{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""), flush=True)
        if not cond:
            failures.append(name)

    try:
        h = requests.get(f"{base}/api/health", timeout=10).json()
        ok("服务健康", h.get("ok") is True, str(h))
        q = requests.get(f"{base}/api/queue", timeout=10).json()
        print(f"[{ts()}] 队列状态：开单 counts={q.get('counts')} 流水线={q.get('pipeline')}", flush=True)

        home = requests.get(base + "/", timeout=10).text
        ok("首页存在“模拟慢校验”勾选框", 'name="slow"' in home)
        ok("首页展示两阶段流水线计数", "两阶段流水线状态" in home)
        ok("中心开单页可打开", requests.get(f"{base}/orders/new", timeout=10).status_code == 200)

        def upload_sample(filename: str, store: str, slow: bool) -> int:
            with open(SAMPLES / filename, "rb") as fh:
                data = {"store_code": store, "store_name": f"演示门店-{store}"}
                if slow:
                    data["slow"] = "1"
                r = requests.post(
                    f"{base}/merge/upload", data=data,
                    files={"branch_file": (filename, fh, "application/octet-stream")},
                    allow_redirects=False, timeout=300,
                )
            assert r.status_code in (302, 303), r.text[:300]
            bid = int(r.headers["Location"].split("/batches/")[1].split("?")[0])
            print(f"[{ts()}] 上传 {filename} 门店={store} slow={slow} -> 批次 #{bid} "
                  f"页面 {base}/batches/{bid}", flush=True)
            return bid

        def batch(bid: int) -> dict:
            return requests.get(f"{base}/batches/{bid}/status", timeout=10).json()["batch"]

        def wait_batch(bid: int, timeout: float = 120) -> dict:
            t0 = time.time()
            last = {}
            while time.time() - t0 < timeout:
                last = batch(bid)
                if last["status"] in ("succeeded", "failed"):
                    return last
                time.sleep(0.25)
            raise TimeoutError(last)

        # 1) 慢校验首批（ST01 + 样例文件，勾选慢校验；Compose 默认额外 8s）
        bid1 = upload_sample("branch_store_01.db", "ST01", slow=True)

        # 2) 立刻从原网页同一表单提交中心开单
        order_no = f"WEB-DEMO-{time.strftime('%H%M%S')}"
        r = requests.post(
            f"{base}/orders",
            data=[("order_no", order_no), ("customer_name", "慢校验演示客户"),
                  ("contact", "13800000000"), ("remark", "web_demo 慢校验期间开单"),
                  ("item_product_name", "演示商品-可乐"), ("item_sku", "DEMO-COLA"),
                  ("item_quantity", "2"), ("item_unit_price", "3.50")],
            allow_redirects=False, timeout=60,
        )
        assert r.status_code in (302, 303), r.text[:300]
        job_uuid = r.headers["Location"].rstrip("/").split("/jobs/")[1]
        print(f"[{ts()}] 中心开单已提交：{order_no}，任务页 {base}/jobs/{job_uuid}", flush=True)

        t0 = time.time()
        job = {}
        b1_at_order_done = ""
        while time.time() - t0 < 60:
            job = requests.get(f"{base}/jobs/{job_uuid}/status", timeout=10).json()["job"]
            if job["status"] in ("succeeded", "failed"):
                b1_at_order_done = batch(bid1)["status"]
                break
            time.sleep(0.1)
        ok("慢校验期间中心开单成功入库", job.get("status") == "succeeded",
           f"单号={job.get('result_obj', {}).get('order_no')} "
           f"实际等待={job.get('total_wait_ms')}ms（排队 {job.get('queue_wait_ms')} + 处理 {job.get('process_ms')}）")
        ok("开单完成时 ST01 批次仍在校验/等待阶段（订单先于分库入库）",
           b1_at_order_done in ("queued", "validating", "validated"),
           f"此时批次状态={b1_at_order_done}")

        # 3) 快速第二批（ST02），观察乱序通过、顺序入库
        bid2 = upload_sample("branch_store_02.db", "ST02", slow=False)
        saw_out_of_order = False
        deadline = time.time() + 20
        s1 = s2 = ""
        while time.time() < deadline:
            s1, s2 = batch(bid1)["status"], batch(bid2)["status"]
            if s2 == "validated" and s1 in ("queued", "validating"):
                saw_out_of_order = True
                break
            if s2 in ("succeeded", "failed"):
                break
            time.sleep(0.1)
        ok("后上传的 ST02 先通过校验（乱序完成）", saw_out_of_order, f"ST01={s1} ST02={s2}")

        b1 = wait_batch(bid1)
        b2 = wait_batch(bid2)
        ok("ST01 慢批次成功：21 单迁入、1 张换号",
           b1["status"] == "succeeded" and b1["inserted_orders"] == 21 and b1["renumbered"] == 1,
           f"status={b1['status']} orders={b1.get('inserted_orders')} renum={b1.get('renumbered')} "
           f"校验耗时={b1.get('validation_ms')}ms 入库={b1.get('merge_ms')}ms")
        ok("ST02 批次成功：16 单迁入、1 张换号，且在 ST01 之后按登记顺序入库",
           b2["status"] == "succeeded" and b2["inserted_orders"] == 16 and b2["renumbered"] == 1
           and (b1.get("finished_ms") or 0) <= (b2.get("finished_ms") or 0),
           f"b1_fin={b1.get('finished_ms')} b2_fin={b2.get('finished_ms')} 顺序等待={b2.get('merge_wait_ms')}ms")

        def lookup(store: str, no: str) -> dict:
            rr = requests.get(f"{base}/api/lookup", params={"store_code": store, "original_no": no}, timeout=10)
            return rr.json().get("mapping", {}) if rr.status_code == 200 else {}

        m1 = lookup("ST01", "SO-1001")
        ok("查单 ST01/SO-1001 -> SO-1001-ST01", m1.get("central_order_no") == "SO-1001-ST01",
           str(m1.get("central_order_no")))
        m2 = lookup("ST02", "SO-1002")
        ok("查单 ST02/SO-1002 -> SO-1002-ST02", m2.get("central_order_no") == "SO-1002-ST02",
           str(m2.get("central_order_no")))
        ok("刚开的网页中心单可在订单列表查到",
           order_no in requests.get(f"{base}/orders", params={"q": order_no}, timeout=10).text, order_no)

        # 4) 失败批 + 后续好批（失败续批）
        bid3 = upload_sample("branch_bad_orphan.db", "ST03", slow=False)
        b3 = wait_batch(bid3, timeout=60)
        ok("孤儿坏库 ST03 批次失败且为 orphan_detail",
           b3["status"] == "failed" and b3["error_kind"] == "orphan_detail", b3.get("message", "")[:120])
        ok("失败门店查单 404",
           requests.get(f"{base}/api/lookup", params={"store_code": "ST03", "original_no": "ST03-0001"},
                        timeout=10).status_code == 404)

        with tempfile.TemporaryDirectory(prefix="web-demo-") as td:
            after = Path(td) / "after_failure.db"
            write_simple_branch(after, store_code="ST-AFTER", store_name="失败后续批店",
                                order_nos=["AFTER-DEMO-1"], products_per_order=1)
            with open(after, "rb") as fh:
                rr = requests.post(
                    f"{base}/merge/upload",
                    data={"store_code": "ST-AFTER", "store_name": "失败后续批店"},
                    files={"branch_file": ("after_failure.db", fh, "application/octet-stream")},
                    allow_redirects=False, timeout=120,
                )
            bid4 = int(rr.headers["Location"].split("/batches/")[1].split("?")[0])
        b4 = wait_batch(bid4, timeout=60)
        ok("前一批失败后 ST-AFTER 继续处理并成功",
           b4["status"] == "succeeded" and b4["inserted_orders"] == 1, b4.get("message", "")[:120])
        m4 = lookup("ST-AFTER", "AFTER-DEMO-1")
        ok("后续批次单号对照可查 AFTER-DEMO-1", m4.get("central_order_no") == "AFTER-DEMO-1",
           str(m4.get("central_order_no")))

        print("\n演示页面（可在浏览器打开观察）：", flush=True)
        print(f"  首页        {base}/", flush=True)
        print(f"  慢批次 #1   {base}/batches/{bid1}", flush=True)
        print(f"  快速批次 #2 {base}/batches/{bid2}", flush=True)
        print(f"  开单任务    {base}/jobs/{job_uuid}", flush=True)
        print(f"  查单        {base}/lookup?store_code=ST01&original_no=SO-1001", flush=True)
    except Exception as exc:  # noqa: BLE001
        print(f"[FAIL] 演示脚本异常：{type(exc).__name__}: {exc}", flush=True)
        import traceback

        traceback.print_exc()
        failures.append("exception")

    if failures:
        print(f"\n==== WEB DEMO FAILED: {len(failures)} 项 — {failures} ====", flush=True)
        return 1
    print("\n==== WEB DEMO PASSED：慢校验期间开单、乱序校验/顺序入库、同号换号、失败续批均验证 ====", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

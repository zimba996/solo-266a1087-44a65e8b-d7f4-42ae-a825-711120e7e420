#!/usr/bin/env python3
"""验证 Docker Compose 演示路径：SEED_DEMO=1 启动 + 上传 samples/ 下随仓库分发的样例。

覆盖：中心种子单 SO-1001/SO-1002 → 上传 store_01/store_02 触发重号换号 →
孤儿样例失败回滚 → 重传返回首次对照 → 主要页面可打开。
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import requests

REPO = Path(__file__).resolve().parent.parent
SAMPLES = REPO / "samples"


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def wait_health(base: str, proc: subprocess.Popen, timeout: float = 60) -> None:
    t0 = time.time()
    while time.time() - t0 < timeout:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited {proc.returncode}")
        try:
            if requests.get(f"{base}/api/health", timeout=3).ok:
                return
        except requests.RequestException:
            pass
        time.sleep(0.5)
    raise TimeoutError("health timeout")


def wait_batch(base: str, bid: int, timeout: float = 60) -> dict:
    t0 = time.time()
    while time.time() - t0 < timeout:
        b = requests.get(f"{base}/batches/{bid}/status", timeout=10).json()["batch"]
        if b["status"] in ("succeeded", "failed"):
            return b
        time.sleep(0.2)
    raise TimeoutError(bid)


def upload(base: str, name: str, store: str) -> tuple[int, str]:
    with open(SAMPLES / name, "rb") as fh:
        r = requests.post(
            f"{base}/merge/upload",
            data={"store_code": store, "store_name": f"样例门店-{store}"},
            files={"branch_file": (name, fh, "application/octet-stream")},
            allow_redirects=False, timeout=120,
        )
    assert r.status_code in (302, 303), r.text[:300]
    loc = r.headers["Location"]
    return int(loc.split("/batches/")[1].split("?")[0]), loc


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="demo-smoke-"))
    data_dir, up_dir = work / "data", work / "uploads"
    data_dir.mkdir(); up_dir.mkdir()
    port = free_port()
    env = {
        **os.environ.copy(),
        "CENTRAL_DB": str(data_dir / "central.db"),
        "UPLOAD_DIR": str(up_dir),
        "SEED_DEMO": "1",
        "RUN_QUEUE_WORKER": "1",
        "PYTHONPATH": str(REPO),
        "TZ": "Asia/Shanghai",
    }
    log = open(work / "server.log", "wb")  # noqa: SIM115 - 子进程日志，finally 中关闭
    proc = subprocess.Popen(
        [sys.executable, "-m", "gunicorn", "-w", "1", "-k", "gthread", "--threads", "8",
         "-b", f"127.0.0.1:{port}", "--timeout", "120", "wsgi:app"],
        cwd=str(REPO), env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    base = f"http://127.0.0.1:{port}"
    failures: list[str] = []
    try:
        wait_health(base, proc)
        print(f"[ok] server {base} (SEED_DEMO=1)")

        orders_page = requests.get(f"{base}/orders", params={"q": "SO-100"}, timeout=10).text
        for no in ("SO-1001", "SO-1002"):
            if no not in orders_page:
                failures.append(f"种子中心单 {no} 未出现在订单列表")
        print("[ok] 中心演示种子 SO-1001/SO-1002 已写入" if not failures else f"[FAIL] {failures}")

        b1, _loc1 = upload(base, "branch_store_01.db", "ST01")
        r1 = wait_batch(base, b1)
        ok1 = r1["status"] == "succeeded" and r1["renumbered"] == 1 and r1["inserted_orders"] == 21
        print(f"[{'ok' if ok1 else 'FAIL'}] store_01 批次#{b1}: {r1['status']} renumbered={r1['renumbered']} orders={r1['inserted_orders']}")
        if not ok1:
            failures.append(f"store_01 batch: {r1}")

        m = requests.get(f"{base}/api/lookup", params={"store_code": "ST01", "original_no": "SO-1001"}, timeout=10)
        mj = m.json()
        okm = m.status_code == 200 and mj.get("mapping", {}).get("central_order_no") == "SO-1001-ST01"
        print(f"[{'ok' if okm else 'FAIL'}] ST01/SO-1001 -> {mj.get('mapping', {}).get('central_order_no')}")
        if not okm:
            failures.append("ST01 SO-1001 mapping")

        b2, _ = upload(base, "branch_store_02.db", "ST02")
        r2 = wait_batch(base, b2)
        ok2 = r2["status"] == "succeeded" and r2["renumbered"] == 1
        print(f"[{'ok' if ok2 else 'FAIL'}] store_02 批次#{b2}: {r2['status']} renumbered={r2['renumbered']}")
        if not ok2:
            failures.append(f"store_02 batch: {r2}")

        b3, _ = upload(base, "branch_bad_orphan.db", "ST03")
        r3 = wait_batch(base, b3)
        ok3 = r3["status"] == "failed" and r3["error_kind"] == "orphan_detail"
        print(f"[{'ok' if ok3 else 'FAIL'}] bad_orphan 批次#{b3}: {r3['status']} kind={r3['error_kind']}")
        if not ok3:
            failures.append(f"bad batch: {r3}")
        m3 = requests.get(f"{base}/api/lookup", params={"store_code": "ST03", "original_no": "ST03-0001"}, timeout=10)
        if m3.status_code != 404:
            failures.append(f"ST03 lookup expected 404 got {m3.status_code}")

        b1b, loc1b = upload(base, "branch_store_01.db", "ST01")
        ok4 = b1b == b1 and "reused=1" in loc1b
        print(f"[{'ok' if ok4 else 'FAIL'}] 重传 store_01 回到首次批次 #{b1} (loc={loc1b})")
        if not ok4:
            failures.append("reupload idempotency")

        for path in ("/", "/lookup", "/orders/new", "/orders", f"/batches/{b1}", "/jobs/nonexistent"):
            code = requests.get(base + path, timeout=10).status_code
            expected = 404 if path.endswith("/jobs/nonexistent") else 200
            if code != expected:
                failures.append(f"page {path} -> {code} (expected {expected})")
        print("[ok] 主要页面 GET 状态码检查完成（/jobs/nonexistent 期望 404）")

        # 开一个网页中心单并等待完成，确认种子库上队列也正常
        jr = requests.post(
            f"{base}/orders",
            data=[("order_no", ""), ("customer_name", "冒烟开单"), ("contact", ""), ("remark", ""),
                  ("item_product_name", "冒烟商品"), ("item_sku", "SMK-1"),
                  ("item_quantity", "1"), ("item_unit_price", "6.6")],
            allow_redirects=False, timeout=30,
        )
        ju = jr.headers["Location"].rstrip("/").split("/jobs/")[1]
        t0 = time.time()
        while time.time() - t0 < 30:
            j = requests.get(f"{base}/jobs/{ju}/status", timeout=10).json()["job"]
            if j["status"] in ("succeeded", "failed"):
                break
            time.sleep(0.2)
        ok5 = j["status"] == "succeeded"
        print(f"[{'ok' if ok5 else 'FAIL'}] 种子库上网页开单: {j['status']} no={j.get('result_obj',{}).get('order_no')} wait={j.get('total_wait_ms')}ms")
        if not ok5:
            failures.append(f"smoke order: {j.get('error')}")

    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()

    print(f"\nworkdir: {work}")
    if failures:
        print("DEMO SMOKE FAILED:", json.dumps(failures, ensure_ascii=False))
        return 1
    print("==== DEMO SMOKE PASSED ====")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

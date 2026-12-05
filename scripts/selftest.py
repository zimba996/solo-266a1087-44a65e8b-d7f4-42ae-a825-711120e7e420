#!/usr/bin/env python3
"""交付前端到端自测（两阶段流水线版）：用与 Dockerfile 完全相同的 gunicorn 入口
拉起真实网页，验证本轮需求：

  1. 同号规则：中心单先用掉原单号（网页开单 SHARED-NO），随后两个分库的重号旧单
     按 `原号-门店编码` 换号；
  2. 慢校验不挡开单：第一批勾选“模拟慢校验”（SLOW_VALIDATE_SECONDS=5），
     第二批快速校验并先通过（观察到 validated 而首批仍 validating）；
     慢校验窗口内并发提交 12 个网页开单，全部快速成功（total_wait 远小于校验窗口）；
  3. 登记顺序入库：两批最终按批次 id 顺序提交（finished_ms 递增，后批有顺序等待）；
  4. 前一批失败后继续下一批：孤儿明细分库 failed 回滚，其后的好批次成功迁入；
  5. 3 万单压测分库合库成功、计数精确、完整性 ok；
  6. 同店同文件重传回到首次批次（reused=1），对照不变；
  7. /api/health 与 /api/queue 暴露开单通道与流水线状态。

进程级“kill -9 + 原数据卷重启恢复”由 scripts/restart_check.py 单独验证；
浏览器式演示驱动见 scripts/web_demo.py。

用法：
    python scripts/selftest.py                 # 自动拉起临时 gunicorn
    python scripts/selftest.py --base-url http://127.0.0.1:8000
"""
from __future__ import annotations

import argparse
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

from app.samplegen import (
    write_demo_orphan_bad,
    write_simple_branch,
    write_stress_branch,
)

SLOW_SECONDS = "5"


class Report:
    def __init__(self) -> None:
        self.checks: list[dict] = []

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""), flush=True)
        return bool(ok)

    @property
    def passed(self) -> bool:
        return all(c["ok"] for c in self.checks)


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def counts(db_path: Path) -> dict:
    con = sqlite3.connect(str(db_path))
    try:
        return {
            "orders": con.execute("SELECT COUNT(*) FROM orders").fetchone()[0],
            "items": con.execute("SELECT COUNT(*) FROM order_items").fetchone()[0],
            "mappings": con.execute("SELECT COUNT(*) FROM number_mappings").fetchone()[0],
            "batches": con.execute("SELECT COUNT(*) FROM merge_batches").fetchone()[0],
            "jobs": con.execute("SELECT COUNT(*) FROM jobs").fetchone()[0],
        }
    finally:
        con.close()


def wait_health(base: str, proc: subprocess.Popen | None = None, timeout: float = 60) -> None:
    t0 = time.time()
    last_err = ""
    while time.time() - t0 < timeout:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"server exited early with code {proc.returncode}")
        try:
            r = requests.get(f"{base}/api/health", timeout=3)
            if r.status_code == 200 and r.json().get("ok"):
                return
        except requests.RequestException as exc:
            last_err = str(exc)
        time.sleep(0.5)
    raise TimeoutError(f"server not healthy within {timeout}s: {last_err}")


def wait_batch(base: str, batch_id: int, timeout: float = 240) -> dict:
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        r = requests.get(f"{base}/batches/{batch_id}/status", timeout=10)
        r.raise_for_status()
        last = r.json()["batch"]
        if last["status"] in ("succeeded", "failed"):
            return last
        time.sleep(0.2)
    raise TimeoutError(f"batch {batch_id} did not finish: {last}")


def wait_job(base: str, uuid_: str, timeout: float = 240) -> dict:
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        r = requests.get(f"{base}/jobs/{uuid_}/status", timeout=10)
        r.raise_for_status()
        last = r.json()["job"]
        if last["status"] in ("succeeded", "failed"):
            return last
        time.sleep(0.2)
    raise TimeoutError(f"job {uuid_} did not finish: {last}")


def batch_status(base: str, batch_id: int) -> dict:
    return requests.get(f"{base}/batches/{batch_id}/status", timeout=10).json()["batch"]


def upload_file(base: str, path: Path, store: str, store_name: str = "自测门店",
                slow: bool = False) -> tuple[int, str]:
    data = {"store_code": store, "store_name": store_name}
    if slow:
        data["slow"] = "1"
    with open(path, "rb") as fh:
        r = requests.post(
            f"{base}/merge/upload",
            data=data,
            files={"branch_file": (path.name, fh, "application/octet-stream")},
            allow_redirects=False, timeout=300,
        )
    if r.status_code not in (302, 303):
        raise AssertionError(f"upload {path.name} -> {r.status_code}: {r.text[:300]}")
    loc = r.headers["Location"]
    batch_id = int(loc.split("/batches/")[1].split("?")[0])
    return batch_id, loc


def post_order(base: str, *, customer: str, order_no: str = "",
               items: list[tuple] | None = None) -> str:
    items = items or [("自测商品", "SKU-1", "1", "10.00")]
    data: list[tuple[str, str]] = [
        ("order_no", order_no), ("customer_name", customer),
        ("contact", "13800000000"), ("remark", "selftest"),
    ]
    for name, sku, qty, price in items:
        data.append(("item_product_name", name))
        data.append(("item_sku", sku))
        data.append(("item_quantity", str(qty)))
        data.append(("item_unit_price", str(price)))
    r = requests.post(f"{base}/orders", data=data, allow_redirects=False, timeout=120)
    if r.status_code not in (302, 303):
        raise AssertionError(f"create order -> {r.status_code}: {r.text[:300]}")
    return r.headers["Location"].rstrip("/").split("/jobs/")[1]


def spawn_server(workdir: Path, port: int):
    data_dir = workdir / "data"
    upload_dir = workdir / "uploads"
    data_dir.mkdir(parents=True, exist_ok=True)
    upload_dir.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env.update({
        "CENTRAL_DB": str(data_dir / "central.db"),
        "UPLOAD_DIR": str(upload_dir),
        "SEED_DEMO": "0",
        "RUN_QUEUE_WORKER": "1",
        "MERGE_VALIDATE_WORKERS": "2",
        "SLOW_VALIDATE_SECONDS": SLOW_SECONDS,
        "MAX_UPLOAD_MB": "128",
        "PYTHONPATH": str(REPO),
        "TZ": "Asia/Shanghai",
    })
    log_fh = open(workdir / "server.log", "wb")  # noqa: SIM115 - 子进程日志，finally 中关闭
    cmd = [
        sys.executable, "-m", "gunicorn",
        "-w", "1", "-k", "gthread", "--threads", "16",
        "-b", f"127.0.0.1:{port}",
        "--timeout", "300",
        "--access-logfile", "-",
        "--error-logfile", str(workdir / "gunicorn-error.log"),
        "wsgi:app",
    ]
    # 新进程组，便于 restart_check 式整体 kill；本脚本结束时 terminate 主进程即可
    proc = subprocess.Popen(cmd, cwd=str(REPO), env=env, stdout=log_fh,
                            stderr=subprocess.STDOUT, start_new_session=True)
    base = f"http://127.0.0.1:{port}"
    wait_health(base, proc)
    return proc, base, data_dir / "central.db", log_fh


def run_scenarios(base: str, db_path: Path | None, workdir: Path, rep: Report) -> None:
    # ------------------------------------------------------------ 0. 健康/流水线 API
    h = requests.get(f"{base}/api/health", timeout=10).json()
    rep.check(
        "健康检查：开单 worker 与合库流水线均存活",
        h.get("ok") is True and h.get("worker_alive") is True and h.get("pipeline_alive") is True,
        json.dumps(h, ensure_ascii=False),
    )
    q = requests.get(f"{base}/api/queue", timeout=10).json()
    rep.check("队列 API 含开单计数与流水线各阶段计数",
              "counts" in q and "pipeline" in q and "validating" in q["pipeline"],
              json.dumps(q, ensure_ascii=False)[:300])
    home = requests.get(f"{base}/", timeout=10).text
    rep.check("原网页首页含“模拟慢校验”勾选框", 'name="slow"' in home and "慢校验" in home, "")
    new_page = requests.get(f"{base}/orders/new", timeout=10).text
    rep.check("中心开单页说明独立快速通道", "不会阻塞本单入库" in new_page, "")

    # ------------------------------------------------------------ 1. 同号：中心先占用 SHARED-NO
    uuid_pre = post_order(base, customer="中心先入库客户", order_no="SHARED-NO",
                          items=[("中心在先商品", "C-1", 1, 9.9)])
    job_pre = wait_job(base, uuid_pre)
    rep.check("前置中心单 SHARED-NO 开单成功（中心先用原单号）",
              job_pre["status"] == "succeeded" and job_pre["result_obj"].get("order_no") == "SHARED-NO",
              f"status={job_pre['status']} wait={job_pre.get('total_wait_ms')}ms err={job_pre.get('error','')}")

    # ------------------------------------------------------------ 2. 慢校验 + 乱序通过 + 顺序入库
    slow1 = workdir / "slow_reg1.db"
    write_simple_branch(slow1, store_code="ST-REG1", store_name="登记一号店",
                        order_nos=["SHARED-NO", "REG1-ONLY"], products_per_order=2)
    fast2 = workdir / "fast_reg2.db"
    write_simple_branch(fast2, store_code="ST-REG2", store_name="登记二号店",
                        order_nos=["SHARED-NO", "REG2-ONLY"], products_per_order=1)

    bid1, _loc1 = upload_file(base, slow1, "ST-REG1", "登记一号店", slow=True)
    bid2, _loc2 = upload_file(base, fast2, "ST-REG2", "登记二号店", slow=False)
    rep.check(f"两个批次登记成功（#{bid1} 先、#{bid2} 后）", bid1 < bid2, f"bid1={bid1} bid2={bid2}")

    # 观察“后交的 B2 先通过校验”
    saw_out_of_order = False
    s1 = s2 = ""
    deadline = time.time() + 15
    while time.time() < deadline:
        s1 = batch_status(base, bid1)["status"]
        s2 = batch_status(base, bid2)["status"]
        if s2 == "validated" and s1 in ("queued", "validating"):
            saw_out_of_order = True
            break
        if s2 in ("succeeded", "failed"):
            break
        time.sleep(0.05)
    rep.check("后登记批次先通过校验（B2=validated 时 B1 仍在校验）",
              saw_out_of_order, f"b1={s1} b2={s2}")

    # 慢校验窗口内并发提交 12 个网页开单，并记录每单完成时 B1 的阶段
    N = 12
    observations: list[dict] = []
    obs_lock = threading.Lock()

    def one_order(i: int) -> None:
        try:
            u = post_order(base, customer=f"慢校验开单客户{i:02d}",
                           items=[(f"慢窗口商品{i}", f"SL-{i}", (i % 3) + 1, 12.5)])
            j = wait_job(base, u, timeout=120)
            b1_now = batch_status(base, bid1)["status"]
            with obs_lock:
                observations.append({"i": i, "job": j, "b1_status_at_done": b1_now})
        except Exception as exc:  # noqa: BLE001
            with obs_lock:
                observations.append({"i": i, "error": f"{type(exc).__name__}: {exc}"})

    wall_start = time.time()
    with ThreadPoolExecutor(max_workers=N) as pool:
        list(pool.map(one_order, range(N)))
    submit_wall = time.time() - wall_start
    print(f"  {N} 个慢窗口开单完成观察，墙钟 {submit_wall:.2f}s", flush=True)

    ok_obs = [o for o in observations if o.get("job", {}).get("status") == "succeeded"]
    rep.check(f"慢校验期间 {N} 个网页开单全部成功", len(ok_obs) == N,
              f"succeeded={len(ok_obs)}/{N} errors={[o.get('error') for o in observations if o.get('error')]}")
    waits = sorted(o["job"].get("total_wait_ms", 0) for o in ok_obs)
    max_wait = max(waits) if waits else -1
    print("  慢窗口开单 total_wait_ms:", waits, flush=True)
    rep.check("开单实际等待均远小于 5s 慢校验窗口（校验不挡开单）",
              bool(waits) and max_wait < 3000, f"min={waits[0] if waits else None} max={max_wait}")
    open_during = [o for o in ok_obs if o["b1_status_at_done"] in ("queued", "validating", "validated")]
    rep.check("每张开单完成时首批分库仍未入库（开单先于分库入库）",
              len(open_during) == N,
              f"b1_status_at_done={sorted({o['b1_status_at_done'] for o in ok_obs})}")

    b1 = wait_batch(base, bid1, timeout=120)
    b2 = wait_batch(base, bid2, timeout=120)
    rep.check("慢校验首批最终成功（2 单）", b1["status"] == "succeeded" and b1["inserted_orders"] == 2,
              f"status={b1['status']} msg={b1.get('message','')[:120]}")
    rep.check("快速次批最终成功（2 单）", b2["status"] == "succeeded" and b2["inserted_orders"] == 2,
              f"status={b2['status']} msg={b2.get('message','')[:120]}")
    rep.check("入库严格按登记顺序：B1 finished_ms < B2 finished_ms，且 B2 记录顺序等待",
              b1["finished_ms"] and b2["finished_ms"] and b1["finished_ms"] < b2["finished_ms"]
              and (b2.get("merge_wait_ms") or 0) >= 3000,
              f"b1_finished={b1['finished_ms']} b2_finished={b2['finished_ms']} "
              f"b2_merge_wait={b2.get('merge_wait_ms')}ms b1_validation={b1.get('validation_ms')}ms")
    rep.check("慢校验耗时被如实记录（B1 validation_ms >= 4500）",
              (b1.get("validation_ms") or 0) >= 4500, f"validation_ms={b1.get('validation_ms')}")

    # 同号对照：中心 SHARED-NO 保留；两批旧单分别换号
    r = requests.get(f"{base}/api/lookup", params={"store_code": "ST-REG1", "original_no": "SHARED-NO"}, timeout=10)
    m1 = r.json().get("mapping", {}) if r.status_code == 200 else {}
    rep.check("ST-REG1/SHARED-NO -> SHARED-NO-ST-REG1（登记在先批次换号）",
              r.status_code == 200 and m1.get("central_order_no") == "SHARED-NO-ST-REG1"
              and m1.get("renumbered") == 1, f"mapping={m1.get('central_order_no')}")
    r = requests.get(f"{base}/api/lookup", params={"store_code": "ST-REG2", "original_no": "SHARED-NO"}, timeout=10)
    m2 = r.json().get("mapping", {}) if r.status_code == 200 else {}
    rep.check("ST-REG2/SHARED-NO -> SHARED-NO-ST-REG2（后登记批次同样按规则换号）",
              r.status_code == 200 and m2.get("central_order_no") == "SHARED-NO-ST-REG2"
              and m2.get("renumbered") == 1, f"mapping={m2.get('central_order_no')}")
    r = requests.get(f"{base}/api/lookup", params={"store_code": "ST-REG1", "original_no": "REG1-ONLY"}, timeout=10)
    rep.check("不重号旧单 REG1-ONLY 保留原号",
              r.status_code == 200 and r.json()["mapping"]["central_order_no"] == "REG1-ONLY", "")
    page = requests.get(f"{base}/orders", params={"q": "SHARED-NO"}, timeout=10).text
    rep.check("订单列表同时可见中心 SHARED-NO 与两个换号单",
              "SHARED-NO" in page and "SHARED-NO-ST-REG1" in page and "SHARED-NO-ST-REG2" in page, "")

    if db_path:
        con = sqlite3.connect(str(db_path))
        try:
            central = con.execute("SELECT source FROM orders WHERE order_no='SHARED-NO'").fetchone()
            dup = con.execute("SELECT COUNT(*) c FROM (SELECT order_no FROM orders GROUP BY order_no HAVING COUNT(*)>1)").fetchone()[0]
            rep.check("中心 SHARED-NO 仍为 central 且全库无重复中心单号",
                      central is not None and central[0] == "central" and dup == 0, f"central={central} dup={dup}")
        finally:
            con.close()

    # ------------------------------------------------------------ 3. 失败续批 + 压测
    bad = workdir / "bad_orphan.db"
    write_demo_orphan_bad(bad)
    before_bad = counts(db_path) if db_path else None
    bid_bad, _ = upload_file(base, bad, "ST03", "东郊便民店")
    batch_bad = wait_batch(base, bid_bad, timeout=60)
    rep.check("孤儿明细分库批次标记 failed(orphan_detail)",
              batch_bad["status"] == "failed" and batch_bad["error_kind"] == "orphan_detail",
              f"kind={batch_bad.get('error_kind')} msg={batch_bad.get('message','')[:160]}")

    # 失败批之后再登记一个好批：必须继续处理并成功
    after_bad_good = workdir / "after_failure.db"
    write_simple_branch(after_bad_good, store_code="ST-AFTER", store_name="失败后续批门店",
                        order_nos=["AFTER-1", "AFTER-2", "AFTER-3"], products_per_order=1)
    bid_after, _ = upload_file(base, after_bad_good, "ST-AFTER", "失败后续批门店")
    batch_after = wait_batch(base, bid_after, timeout=60)
    rep.check("前一批失败后下一批继续处理并成功（失败不中断流水线）",
              batch_after["status"] == "succeeded" and batch_after["inserted_orders"] == 3,
              f"after#{bid_after} status={batch_after['status']} msg={batch_after.get('message','')[:120]}")
    la = requests.get(f"{base}/api/lookup", params={"store_code": "ST-AFTER", "original_no": "AFTER-2"}, timeout=10)
    rep.check("失败后续批的单号对照可查", la.status_code == 200
              and la.json()["mapping"]["central_order_no"] == "AFTER-2", "")

    time.sleep(0.3)
    after_bad = counts(db_path) if db_path else None
    if before_bad and after_bad:
        # 失败批与后续好批都已落库：失败批自身不写订单/明细/对照；后续批 +3 单
        rep.check("失败批次未写入订单/明细/对照（回滚计数不变）",
                  after_bad["orders"] - before_bad["orders"] == 3
                  and after_bad["mappings"] - before_bad["mappings"] == 3,
                  f"before={before_bad} after={after_bad}")
    lr = requests.get(f"{base}/api/lookup", params={"store_code": "ST03", "original_no": "ST03-0001"}, timeout=10)
    rep.check("失败门店查询返回 404", lr.status_code == 404, f"http={lr.status_code}")

    stress = workdir / "stress_30k.db"
    t_gen = time.time()
    write_stress_branch(stress, "ST-CONC", order_count=30000, items_per_order=2)
    print(f"  压测分库生成 {stress.stat().st_size // 1024} KB，用时 {time.time()-t_gen:.2f}s", flush=True)
    before_stress = counts(db_path) if db_path else None
    bid_c, _ = upload_file(base, stress, "ST-CONC", "压测门店")
    batch_c = wait_batch(base, bid_c, timeout=300)
    rep.check("3 万单压测分库按序合库成功（30000 单 / 60000 明细）",
              batch_c["status"] == "succeeded" and batch_c["inserted_orders"] == 30000
              and batch_c["inserted_items"] == 60000,
              f"status={batch_c['status']} orders={batch_c.get('inserted_orders')} "
              f"items={batch_c.get('inserted_items')} merge_ms={batch_c.get('merge_ms')}")
    if before_stress and db_path:
        after_stress = counts(db_path)
        delta_orders = after_stress["orders"] - before_stress["orders"]
        rep.check("压测段订单总数增量精确为 30000", delta_orders == 30000, f"delta={delta_orders}")

    # ------------------------------------------------------------ 4. 重传幂等
    reup = workdir / "reup_same.db"
    write_simple_branch(reup, store_code="ST-R", store_name="复测门店",
                        order_nos=["R-1", "R-2", "R-3"], products_per_order=1)
    bid_r1, _ = upload_file(base, reup, "ST-R", "复测门店")
    batch_r = wait_batch(base, bid_r1)
    rep.check("首次上传复测文件成功", batch_r["status"] == "succeeded", batch_r.get("message", ""))
    m1 = requests.get(f"{base}/api/lookup", params={"store_code": "ST-R", "original_no": "R-1"}, timeout=10).json()["mapping"]
    first_no = m1["central_order_no"]

    bid_r2, loc_r2 = upload_file(base, reup, "ST-R", "复测门店")
    rep.check("同店同文件重传 302 回到首次批次且 reused=1",
              bid_r2 == bid_r1 and f"/batches/{bid_r1}" in loc_r2 and "reused=1" in loc_r2,
              f"first=#{bid_r1} loc={loc_r2}")
    landing = requests.get(f"{base}{loc_r2}", timeout=10)
    rep.check("首次批次页提示“首次记录·重复上传”", landing.status_code == 200 and "首次" in landing.text, "")

    bid_a2, loc_a2 = upload_file(base, slow1, "ST-REG1", "登记一号店", slow=True)
    rep.check("慢校验样例文件重传同样命中首次批次", bid_a2 == bid1 and "reused=1" in loc_a2, f"{loc_a2}")

    if db_path:
        con = sqlite3.connect(str(db_path))
        try:
            nb = con.execute("SELECT COUNT(*) FROM merge_batches WHERE store_code='ST-R'").fetchone()[0]
            nm = con.execute("SELECT COUNT(*) FROM number_mappings WHERE store_code='ST-R'").fetchone()[0]
            no = con.execute(
                "SELECT central_order_no FROM number_mappings WHERE store_code='ST-R' AND original_order_no='R-1'"
            ).fetchone()[0]
            no_orders_r = con.execute("SELECT COUNT(*) FROM orders WHERE store_code='ST-R'").fetchone()[0]
            rep.check("重传后批次/对照/订单无重复且对照号不变",
                      nb == 1 and nm == 3 and no_orders_r == 3 and no == first_no,
                      f"batches={nb} mappings={nm} orders={no_orders_r} r1={no} vs {first_no}")
        finally:
            con.close()

    # ------------------------------------------------------------ 5. 页面渲染 + 完整性
    for path in ("/", "/lookup", "/orders/new", "/orders", f"/batches/{bid1}",
                 f"/batches/{bid_bad}", "/jobs/nonexistent"):
        code = requests.get(base + path, timeout=15).status_code
        expected = 404 if path.endswith("/jobs/nonexistent") else 200
        rep.check(f"页面 {path} -> {code}", code == expected, f"expected {expected}")

    if db_path:
        con = sqlite3.connect(str(db_path))
        try:
            integ = con.execute("PRAGMA integrity_check").fetchone()[0]
            orphan_items = con.execute(
                "SELECT COUNT(*) FROM order_items i LEFT JOIN orders o ON o.id=i.order_id WHERE o.id IS NULL"
            ).fetchone()[0]
            map_orphan = con.execute(
                "SELECT COUNT(*) FROM number_mappings m LEFT JOIN orders o ON o.id=m.order_id WHERE o.id IS NULL"
            ).fetchone()[0]
            dup_nos = con.execute("SELECT COUNT(*) FROM (SELECT order_no FROM orders GROUP BY order_no HAVING COUNT(*)>1)").fetchone()[0]
            rep.check("SQLite integrity_check = ok", integ == "ok", integ)
            rep.check("无孤儿明细 / 无悬空对照 / 无重复中心单号",
                      orphan_items == 0 and map_orphan == 0 and dup_nos == 0,
                      f"orphan_items={orphan_items} map_orphan={map_orphan} dup_nos={dup_nos}")
        finally:
            con.close()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", help="复用已运行的服务，例如 http://127.0.0.1:8000")
    parser.add_argument("--db", help="配合 --base-url 使用的中心库路径（用于直接计数）")
    args = parser.parse_args()

    rep = Report()
    workdir = Path(tempfile.mkdtemp(prefix="merge-selftest-"))
    print(f"selftest workdir: {workdir}", flush=True)

    proc = None
    log_fh = None
    db_path = Path(args.db) if args.db else None
    try:
        if args.base_url:
            base = args.base_url.rstrip("/")
            wait_health(base)
            print(f"using external server {base}", flush=True)
        else:
            port = free_port()
            proc, base, db_path, log_fh = spawn_server(workdir, port)
            print(f"gunicorn started at {base} (db={db_path})", flush=True)

        run_scenarios(base, db_path, workdir, rep)
    except Exception as exc:  # noqa: BLE001
        rep.check("自测脚本未发生异常", False, f"{type(exc).__name__}: {exc}")
        import traceback

        traceback.print_exc()
        if proc is not None:
            err_log = workdir / "gunicorn-error.log"
            if err_log.exists():
                print("---- gunicorn error log tail ----")
                print(err_log.read_text(errors="replace")[-3000:])
    finally:
        if proc is not None:
            try:
                os.killpg(os.getpgid(proc.pid), 15)  # SIGTERM 整个进程组
            except ProcessLookupError:
                pass
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(os.getpgid(proc.pid), 9)
                except ProcessLookupError:
                    pass
                proc.wait(timeout=10)
        if log_fh is not None:
            log_fh.close()
        report_path = workdir / "selftest-report.json"
        report_path.write_text(json.dumps(rep.checks, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\n报告 JSON: {report_path}", flush=True)
        print(f"（工作目录保留在 /tmp：{workdir}）", flush=True)

    passed = sum(1 for c in rep.checks if c["ok"])
    total = len(rep.checks)
    print(f"\n==== SELFTEST {passed}/{total} checks {'PASSED' if rep.passed else 'FAILED'} ====", flush=True)
    return 0 if rep.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())

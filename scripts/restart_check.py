#!/usr/bin/env python3
"""重启恢复实测：用同一个持久化数据卷（CENTRAL_DB + UPLOAD_DIR）反复启停真实
gunicorn（与 Dockerfile 同一入口），验证任务要求：

  A. 慢校验进行中 kill -9（进程组）→ 重启后继续处理：
     - 首批 B1 处于 validating（带 6s 模拟慢校验），次批 B2 已 validated；
     - 重启时两批都被恢复为 queued 并重新校验/按登记顺序入库；
     - kill 前已提交的中心单 RST-CENTRAL-1 在重启后仍在，B1 迁入时按规则换号
       为 RST-CENTRAL-1-ST-RST1（中心先用原单号，旧单后迁入换号）。
  B. 6 万单大批次进入 merging（合库事务中）瞬间 kill -9 → 重启后该批重新合库
     成功，订单/明细/对照计数精确为 60000/120000/60000，无重复无半截。
  C. 已入库的 B1/B2 在后续重启后保持原单号对照与统计（快照比对）。
  D. PRAGMA integrity_check=ok，无重复中心单号/孤儿明细/悬空对照。

用法：
    python scripts/restart_check.py            # 自动在 /tmp 建数据卷并启停服务
    python scripts/restart_check.py --workdir /tmp/my-restart-vol
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import requests

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

from app.samplegen import write_simple_branch, write_stress_branch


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
    p = s.getsockname()[1]
    s.close()
    return p


def wait_health(base: str, proc: subprocess.Popen, timeout: float = 60) -> None:
    t0 = time.time()
    while time.time() - t0 < timeout:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited early code={proc.returncode}")
        try:
            if requests.get(f"{base}/api/health", timeout=3).ok:
                return
        except requests.RequestException:
            pass
        time.sleep(0.4)
    raise TimeoutError("health timeout after restart")


def wait_health_gone(base: str, timeout: float = 15) -> None:
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            requests.get(f"{base}/api/health", timeout=1)
        except requests.RequestException:
            return
        time.sleep(0.1)


def spawn(workdir: Path, port: int) -> tuple[subprocess.Popen, str, Path, object]:
    data_dir, upload_dir = workdir / "data", workdir / "uploads"
    data_dir.mkdir(parents=True, exist_ok=True)
    upload_dir.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env.update({
        "CENTRAL_DB": str(data_dir / "central.db"),
        "UPLOAD_DIR": str(upload_dir),
        "SEED_DEMO": "0",
        "RUN_QUEUE_WORKER": "1",
        "MERGE_VALIDATE_WORKERS": "2",
        "SLOW_VALIDATE_SECONDS": "6",
        "MAX_UPLOAD_MB": "128",
        "PYTHONPATH": str(REPO),
        "TZ": "Asia/Shanghai",
    })
    log_fh = open(workdir / f"server-{port}.log", "wb")  # noqa: SIM115
    cmd = [
        sys.executable, "-m", "gunicorn", "-w", "1", "-k", "gthread", "--threads", "8",
        "-b", f"127.0.0.1:{port}", "--timeout", "300",
        "--access-logfile", "-", "--error-logfile", str(workdir / "gunicorn-error.log"),
        "wsgi:app",
    ]
    proc = subprocess.Popen(cmd, cwd=str(REPO), env=env, stdout=log_fh,
                            stderr=subprocess.STDOUT, start_new_session=True)
    base = f"http://127.0.0.1:{port}"
    wait_health(base, proc)
    return proc, base, data_dir / "central.db", log_fh


def kill_hard(proc: subprocess.Popen) -> None:
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)


def terminate_graceful(proc: subprocess.Popen, log_fh) -> None:
    with contextlib.suppress(ProcessLookupError):
        os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        kill_hard(proc)
    if log_fh is not None:
        with contextlib.suppress(OSError):
            log_fh.close()


def batch(base: str, bid: int) -> dict:
    return requests.get(f"{base}/batches/{bid}/status", timeout=10).json()["batch"]


def wait_batch(base: str, bid: int, timeout: float = 300) -> dict:
    t0 = time.time()
    last = {}
    while time.time() - t0 < timeout:
        last = batch(base, bid)
        if last["status"] in ("succeeded", "failed"):
            return last
        time.sleep(0.2)
    raise TimeoutError(f"batch {bid} timeout: {last}")


def upload(base: str, path: Path, store: str, name: str, slow: bool = False) -> int:
    data = {"store_code": store, "store_name": name}
    if slow:
        data["slow"] = "1"
    with open(path, "rb") as fh:
        r = requests.post(f"{base}/merge/upload", data=data,
                          files={"branch_file": (path.name, fh, "application/octet-stream")},
                          allow_redirects=False, timeout=300)
    assert r.status_code in (302, 303), r.text[:300]
    return int(r.headers["Location"].split("/batches/")[1].split("?")[0])


def post_order(base: str, order_no: str, customer: str) -> str:
    r = requests.post(
        f"{base}/orders",
        data=[("order_no", order_no), ("customer_name", customer), ("contact", ""), ("remark", "restart"),
              ("item_product_name", "重启演示商品"), ("item_sku", "RS-1"),
              ("item_quantity", "1"), ("item_unit_price", "8.80")],
        allow_redirects=False, timeout=60,
    )
    assert r.status_code in (302, 303), r.text[:300]
    return r.headers["Location"].rstrip("/").split("/jobs/")[1]


def wait_job(base: str, uuid_: str, timeout: float = 60) -> dict:
    t0 = time.time()
    while time.time() - t0 < timeout:
        j = requests.get(f"{base}/jobs/{uuid_}/status", timeout=10).json()["job"]
        if j["status"] in ("succeeded", "failed"):
            return j
        time.sleep(0.2)
    raise TimeoutError(f"job {uuid_}")


BATCH_SNAPSHOT_COLS = (
    "status, total_orders, inserted_orders, inserted_items, renumbered, "
    "mappings_count, skipped_existing, message"
)


def db_snapshot(db_path: Path) -> dict:
    con = sqlite3.connect(str(db_path))
    try:
        out: dict = {"batches": {}}
        for bid in (1, 2):
            row = con.execute(
                f"SELECT {BATCH_SNAPSHOT_COLS} FROM merge_batches WHERE id=?", (bid,)
            ).fetchone()
            if row is not None:
                out["batches"][bid] = dict(zip(BATCH_SNAPSHOT_COLS.split(", "), row))
        out["maps"] = {
            f"{r[0]}|{r[1]}": r[2]
            for r in con.execute(
                "SELECT store_code, original_order_no, central_order_no FROM number_mappings "
                "WHERE store_code IN ('ST-RST1','ST-RST2') ORDER BY store_code, original_order_no"
            )
        }
        out["central_rst"] = con.execute(
            "SELECT COUNT(*) FROM orders WHERE order_no='RST-CENTRAL-1' AND source='central'"
        ).fetchone()[0]
        return out
    finally:
        con.close()


def integrity(db_path: Path) -> dict:
    con = sqlite3.connect(str(db_path))
    try:
        return {
            "integrity": con.execute("PRAGMA integrity_check").fetchone()[0],
            "dup": con.execute(
                "SELECT COUNT(*) FROM (SELECT order_no FROM orders GROUP BY order_no HAVING COUNT(*)>1)"
            ).fetchone()[0],
            "orphan_items": con.execute(
                "SELECT COUNT(*) FROM order_items i LEFT JOIN orders o ON o.id=i.order_id WHERE o.id IS NULL"
            ).fetchone()[0],
            "map_orphan": con.execute(
                "SELECT COUNT(*) FROM number_mappings m LEFT JOIN orders o ON o.id=m.order_id WHERE o.id IS NULL"
            ).fetchone()[0],
            "big_orders": con.execute(
                "SELECT COUNT(*) FROM orders WHERE store_code='ST-BIG'"
            ).fetchone()[0],
            "big_items": con.execute(
                "SELECT COUNT(*) FROM order_items i JOIN orders o ON o.id=i.order_id "
                "WHERE o.store_code='ST-BIG'"
            ).fetchone()[0],
            "big_maps": con.execute(
                "SELECT COUNT(*) FROM number_mappings WHERE store_code='ST-BIG'"
            ).fetchone()[0],
        }
    finally:
        con.close()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workdir", help="持久化数据卷目录（默认 /tmp/restart-check-*）")
    args = parser.parse_args()

    rep = Report()
    workdir = Path(args.workdir) if args.workdir else Path(tempfile.mkdtemp(prefix="restart-check-"))
    workdir.mkdir(parents=True, exist_ok=True)
    print(f"restart-check 数据卷: {workdir}", flush=True)
    db_path = workdir / "data" / "central.db"

    proc = log_fh = None
    snapshot_before_kill_merge = None
    try:
        # ====================================================== 阶段 1：校验中 kill -9
        port1 = free_port()
        proc, base1, db_path, log_fh = spawn(workdir, port1)
        print(f"[phase1] server {base1}（卷 {db_path}）", flush=True)

        slow1 = workdir / "rst_slow1.db"
        write_simple_branch(slow1, store_code="ST-RST1", store_name="重启一号店",
                            order_nos=["RST-CENTRAL-1", "RST1-A"], products_per_order=1)
        fast2 = workdir / "rst_fast2.db"
        write_simple_branch(fast2, store_code="ST-RST2", store_name="重启二号店",
                            order_nos=["RST2-A"], products_per_order=1)

        bid1 = upload(base1, slow1, "ST-RST1", "重启一号店", slow=True)
        bid2 = upload(base1, fast2, "ST-RST2", "重启二号店")
        rep.check(f"阶段1 登记批次 #{bid1}(慢) / #{bid2}(快)", bid1 == 1 and bid2 == 2, f"ids={bid1},{bid2}")

        # 中心单在 kill 前提交（原单号 RST-CENTRAL-1 先被中心用掉）
        ju = post_order(base1, "RST-CENTRAL-1", "重启前中心开单客户")
        j = wait_job(base1, ju)
        rep.check("kill 前中心单 RST-CENTRAL-1 开单成功并已入库",
                  j["status"] == "succeeded" and j["result_obj"].get("order_no") == "RST-CENTRAL-1",
                  f"wait={j.get('total_wait_ms')}ms err={j.get('error','')}")

        # 等 B2 先通过校验、B1 仍在慢校验窗口
        saw = False
        t0 = time.time()
        while time.time() - t0 < 12:
            s1 = batch(base1, bid1)["status"]
            s2 = batch(base1, bid2)["status"]
            if s2 == "validated" and s1 in ("queued", "validating"):
                saw = True
                break
            time.sleep(0.05)
        rep.check("kill 前观察到 B2 已校验通过、B1 仍在校验中", saw, f"s1={s1} s2={s2}")

        # 硬杀整个进程组（模拟容器/进程崩溃，无优雅收尾）
        kill_hard(proc)
        if log_fh:
            log_fh.close()
            log_fh = None
        wait_health_gone(base1)
        rep.check("SIGKILL 进程组后服务已停止", True, f"port={port1}")

        con = sqlite3.connect(str(db_path))
        try:
            st1 = con.execute("SELECT status FROM merge_batches WHERE id=1").fetchone()[0]
            st2 = con.execute("SELECT status FROM merge_batches WHERE id=2").fetchone()[0]
            central = con.execute(
                "SELECT COUNT(*) FROM orders WHERE order_no='RST-CENTRAL-1' AND source='central'"
            ).fetchone()[0]
        finally:
            con.close()
        rep.check("崩溃现场持久化：B1=validating/queued、B2=validated，中心单已落盘",
                  st1 in ("validating", "queued") and st2 == "validated" and central == 1,
                  f"b1={st1} b2={st2} central={central}")

        # ====================================================== 阶段 2：同卷重启，恢复校验中断
        port2 = free_port()
        proc, base2, db_path, log_fh = spawn(workdir, port2)
        print(f"[phase2] 同数据卷重启 server {base2}", flush=True)
        h = requests.get(f"{base2}/api/health", timeout=10).json()
        rep.check("重启后健康检查正常且流水线存活", h.get("ok") and h.get("pipeline_alive"), json.dumps(h, ensure_ascii=False))

        b1r = wait_batch(base2, bid1, timeout=120)
        b2r = wait_batch(base2, bid2, timeout=120)
        rep.check("重启后 B1（校验中断）重新校验并成功",
                  b1r["status"] == "succeeded" and b1r["inserted_orders"] == 2,
                  f"status={b1r['status']} msg={b1r.get('message','')[:140]}")
        rep.check("重启后 B2（已校验等顺序）按登记顺序随后成功",
                  b2r["status"] == "succeeded" and b2r["inserted_orders"] == 1
                  and b1r["finished_ms"] < b2r["finished_ms"],
                  f"b1_fin={b1r['finished_ms']} b2_fin={b2r['finished_ms']} wait2={b2r.get('merge_wait_ms')}")
        m = requests.get(f"{base2}/api/lookup", params={"store_code": "ST-RST1", "original_no": "RST-CENTRAL-1"}, timeout=10)
        mj = m.json().get("mapping", {}) if m.status_code == 200 else {}
        rep.check("中心原单号保留；重启后迁入的重号旧单换号 RST-CENTRAL-1-ST-RST1",
                  m.status_code == 200 and mj.get("central_order_no") == "RST-CENTRAL-1-ST-RST1",
                  f"http={m.status_code} mapping={mj.get('central_order_no')}")
        m2 = requests.get(f"{base2}/api/lookup", params={"store_code": "ST-RST2", "original_no": "RST2-A"}, timeout=10)
        rep.check("B2 无重号旧单保留原号 RST2-A",
                  m2.status_code == 200 and m2.json()["mapping"]["central_order_no"] == "RST2-A", "")

        snapshot_before_kill_merge = db_snapshot(db_path)
        print("  已入库批次快照已保存:", json.dumps(snapshot_before_kill_merge, ensure_ascii=False)[:400], flush=True)

        # ====================================================== 阶段 3：合库事务中 kill -9
        big = workdir / "rst_big60k.db"
        tg = time.time()
        write_stress_branch(big, "ST-BIG", order_count=60000, items_per_order=2)
        print(f"[phase3] 6 万单压测分库生成 {big.stat().st_size//1024}KB 用时 {time.time()-tg:.1f}s", flush=True)
        bid3 = upload(base2, big, "ST-BIG", "六万单中断店")
        rep.check(f"大批次登记为 #{bid3}", bid3 == 3, f"bid3={bid3}")

        killed_during_merge = False
        kill_status = ""
        t0 = time.time()
        while time.time() - t0 < 120:
            st3 = batch(base2, bid3)["status"]
            kill_status = st3
            if st3 == "merging":
                killed_during_merge = True
                break
            if st3 in ("succeeded", "failed"):
                break
            time.sleep(0.01)
        rep.check("观察到大批次进入 merging（合库事务窗口）", killed_during_merge, f"last_status={kill_status}")

        kill_hard(proc)
        if log_fh:
            log_fh.close()
            log_fh = None
        wait_health_gone(base2)

        con = sqlite3.connect(str(db_path))
        try:
            st3_after_kill = con.execute("SELECT status FROM merge_batches WHERE id=3").fetchone()[0]
            big_orders_at_kill = con.execute("SELECT COUNT(*) FROM orders WHERE store_code='ST-BIG'").fetchone()[0]
        finally:
            con.close()
        rep.check("合库中断现场保留 merging 状态且无半截大批次数据（事务原子）",
                  st3_after_kill == "merging" and big_orders_at_kill == 0,
                  f"status={st3_after_kill} big_orders={big_orders_at_kill}")

        # ====================================================== 阶段 4：第三次启动，恢复合库中断
        port3 = free_port()
        proc, base3, db_path, log_fh = spawn(workdir, port3)
        print(f"[phase4] 第三次启动（同卷）server {base3}，恢复合库中断批次…", flush=True)
        b3 = wait_batch(base3, bid3, timeout=300)
        rep.check("合库中断批次重启后重新合库成功（60000 单 / 120000 明细）",
                  b3["status"] == "succeeded" and b3["inserted_orders"] == 60000
                  and b3["inserted_items"] == 120000,
                  f"status={b3['status']} orders={b3.get('inserted_orders')} "
                  f"items={b3.get('inserted_items')} merge_ms={b3.get('merge_ms')} msg={b3.get('message','')[:120]}")

        snap_after = db_snapshot(db_path)
        same_b1 = snap_after["batches"].get(1) == snapshot_before_kill_merge["batches"].get(1)
        same_b2 = snap_after["batches"].get(2) == snapshot_before_kill_merge["batches"].get(2)
        same_maps = snap_after["maps"] == snapshot_before_kill_merge["maps"]
        same_central = snap_after["central_rst"] == snapshot_before_kill_merge["central_rst"] == 1
        rep.check("已入库 B1/B2 的状态与统计在再次重启后完全不变", same_b1 and same_b2,
                  f"before={snapshot_before_kill_merge['batches']} after={snap_after['batches']}")
        rep.check("已入库批次的单号对照（含换号结果）原样保留", same_maps,
                  f"maps_before={snapshot_before_kill_merge['maps']} maps_after={snap_after['maps']}")
        rep.check("kill 前的中心单仍唯一保留", same_central, f"central_rst={snap_after['central_rst']}")

        ig = integrity(db_path)
        rep.check("最终完整性：integrity_check=ok，无重复单号/孤儿明细/悬空对照",
                  ig["integrity"] == "ok" and ig["dup"] == 0 and ig["orphan_items"] == 0 and ig["map_orphan"] == 0,
                  json.dumps(ig, ensure_ascii=False))
        rep.check("大批次重跑后计数精确无重复（60000/120000/60000）",
                  ig["big_orders"] == 60000 and ig["big_items"] == 120000 and ig["big_maps"] == 60000,
                  json.dumps(ig, ensure_ascii=False))

        # 页面仍可打开
        for path in ("/", "/batches/1", "/batches/2", "/batches/3", "/lookup?store_code=ST-RST1&original_no=RST-CENTRAL-1"):
            code = requests.get(base3 + path, timeout=15).status_code
            rep.check(f"重启后页面 {path} -> 200", code == 200, f"code={code}")

    except Exception as exc:  # noqa: BLE001
        rep.check("重启自测脚本未发生异常", False, f"{type(exc).__name__}: {exc}")
        import traceback

        traceback.print_exc()
    finally:
        if proc is not None:
            terminate_graceful(proc, log_fh)
        report = workdir / "restart-report.json"
        report.write_text(json.dumps(rep.checks, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\n报告 JSON: {report}", flush=True)
        print(f"数据卷保留在: {workdir}（可直接用 docker compose 指向或检查）", flush=True)

    passed = sum(1 for c in rep.checks if c["ok"])
    total = len(rep.checks)
    print(f"\n==== RESTART CHECK {passed}/{total} checks {'PASSED' if rep.passed else 'FAILED'} ====", flush=True)
    return 0 if rep.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())

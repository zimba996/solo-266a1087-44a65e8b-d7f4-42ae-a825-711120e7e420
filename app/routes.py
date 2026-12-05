"""Web 路由：合库上传与批次、客服查单、中心开单与任务排队页、订单浏览。"""
from __future__ import annotations

import json
import sqlite3
import uuid
from pathlib import Path

from flask import (
    Blueprint,
    abort,
    current_app,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    url_for,
)
from werkzeug.exceptions import RequestEntityTooLarge

from .config import settings
from .db import connect, query_all
from .queue import get_job
from .services import (
    create_batch,
    find_batch_by_file,
    get_order_detail,
    lookup_mapping,
    sha256_file,
)

bp = Blueprint("main", __name__)

ALLOWED_SUFFIXES = {".db", ".sqlite", ".sqlite3", ".db3"}
PAGE_SIZE_BATCH_MAPPINGS = 50
PAGE_SIZE_ORDERS = 30


# ---------------------------------------------------------------- 首页 / 合库

@bp.route("/")
def index():
    con = connect(settings.db_path)
    try:
        batches = con.execute(
            """SELECT b.*,
                      (SELECT COUNT(*) FROM jobs j WHERE j.status='queued') AS queued_jobs,
                      (SELECT COUNT(*) FROM jobs j WHERE j.status='running') AS running_jobs
               FROM merge_batches b ORDER BY b.id DESC LIMIT 12"""
        ).fetchall()
        queue_counts = {
            "queued": con.execute("SELECT COUNT(*) c FROM jobs WHERE status='queued'").fetchone()["c"],
            "running": con.execute("SELECT COUNT(*) c FROM jobs WHERE status='running'").fetchone()["c"],
            "succeeded": con.execute("SELECT COUNT(*) c FROM jobs WHERE status='succeeded'").fetchone()["c"],
            "failed": con.execute("SELECT COUNT(*) c FROM jobs WHERE status='failed'").fetchone()["c"],
        }
        pipeline_counts = current_app.pipeline.counts()  # type: ignore[attr-defined]
        pipeline_alive = getattr(current_app.pipeline, "is_alive", lambda: False)()  # type: ignore[attr-defined]
        stores = con.execute(
            "SELECT store_code, store_name FROM stores ORDER BY store_code"
        ).fetchall()
        stats = {
            "orders": con.execute("SELECT COUNT(*) c FROM orders").fetchone()["c"],
            "merged": con.execute("SELECT COUNT(*) c FROM orders WHERE source='merged'").fetchone()["c"],
            "mappings": con.execute("SELECT COUNT(*) c FROM number_mappings").fetchone()["c"],
            "batches_ok": con.execute("SELECT COUNT(*) c FROM merge_batches WHERE status='succeeded'").fetchone()["c"],
            "batches_failed": con.execute("SELECT COUNT(*) c FROM merge_batches WHERE status='failed'").fetchone()["c"],
        }
    finally:
        con.close()
    return render_template(
        "index.html",
        batches=batches, queue_counts=queue_counts, stores=stores, stats=stats,
        pipeline_counts=pipeline_counts, pipeline_alive=pipeline_alive,
        slow_seconds=settings.demo_slow_seconds,
    )


@bp.route("/merge/upload", methods=["POST"])
def merge_upload():
    store_code = request.form.get("store_code", "").strip()
    store_name = request.form.get("store_name", "").strip()
    if not store_code:
        flash("请填写门店编码——客服需要凭“门店编码 + 原单号”查询历史订单。", "error")
        return redirect(url_for("main.index"))

    upload = request.files.get("branch_file")
    if upload is None or not upload.filename:
        flash("请选择要上传的门店分库文件（仅含 orders、order_items 两张表的 SQLite）。", "error")
        return redirect(url_for("main.index"))

    original_name = Path(upload.filename).name
    suffix = Path(original_name).suffix.lower()
    saved_suffix = suffix if suffix in ALLOWED_SUFFIXES else ".db"
    stored_name = f"{uuid.uuid4().hex}{saved_suffix}"
    dest = settings.upload_dir / stored_name
    settings.upload_dir.mkdir(parents=True, exist_ok=True)
    upload.save(dest)

    try:
        digest = sha256_file(dest)
    except OSError as exc:
        flash(f"上传文件读取失败：{exc}", "error")
        return redirect(url_for("main.index"))

    # 同一门店重传同一文件：直接返回首次批次与首次单号对照
    existing = find_batch_by_file(settings.db_path, store_code, digest)
    if existing is not None:
        dest.unlink(missing_ok=True)  # 本次重复上传的临时副本无需保留
        flash(
            f"门店「{store_code}」的同一文件（SHA-256 一致）已合库，"
            f"返回首次批次 #{existing['id']} 的单号对照，不会重复迁入。",
            "info",
        )
        return redirect(url_for("main.batch_detail", batch_id=existing["id"], reused=1))

    try:
        file_size = dest.stat().st_size
        # 网页勾选“模拟慢校验”时，给本批校验阶段注入演示延迟（真实大库无需勾选）
        slow_requested = request.form.get("slow", "").strip() in ("1", "on", "true", "yes")
        validate_delay_ms = round(settings.demo_slow_seconds * 1000) if slow_requested else 0
        batch_id = create_batch(
            settings.db_path,
            store_code=store_code,
            store_name=store_name,
            filename=original_name,
            file_path=dest,
            sha256=digest,
            file_size=file_size,
            validate_delay_ms=validate_delay_ms,
        )
    except sqlite3.IntegrityError:
        # 并发重传竞态：另一请求已抢先创建 (门店, 文件哈希) 批次，按幂等返回首次
        race = find_batch_by_file(settings.db_path, store_code, digest)
        if race is not None:
            dest.unlink(missing_ok=True)
            flash(
                f"门店「{store_code}」的同一文件正在/已经合库，返回首次批次 #{race['id']} 的单号对照。",
                "info",
            )
            return redirect(url_for("main.batch_detail", batch_id=race["id"], reused=1))
        flash("批次创建失败：文件哈希唯一约束冲突且未找到既有批次。", "error")
        return redirect(url_for("main.index"))
    except Exception as exc:  # noqa: BLE001 - 上传入口必须把任何落库异常转成页面提示而非 500
        flash(f"批次创建失败：{type(exc).__name__}: {exc}", "error")
        return redirect(url_for("main.index"))

    # 登记即进入两阶段流水线：先并发只读校验，再按批次 id（登记顺序）串行入库。
    # 中心开单走独立队列，不会被本批（甚至慢校验）阻塞。
    current_app.pipeline.register(batch_id)  # type: ignore[attr-defined]
    current_app.logger.info(
        "merge batch #%s registered (slow_delay=%dms)", batch_id, validate_delay_ms
    )
    return redirect(url_for("main.batch_detail", batch_id=batch_id))


@bp.app_errorhandler(RequestEntityTooLarge)
def too_large(_exc: RequestEntityTooLarge):
    return render_template(
        "error.html",
        code=413,
        message=f"上传文件超过上限 {settings.max_upload_mb}MB。",
    ), 413


@bp.route("/batches/<int:batch_id>")
def batch_detail(batch_id: int):
    con = connect(settings.db_path)
    try:
        batch = con.execute("SELECT * FROM merge_batches WHERE id=?", (batch_id,)).fetchone()
        if batch is None:
            abort(404)
        page = max(1, request.args.get("page", 1, type=int))
        q = request.args.get("q", "").strip()
        where = "WHERE m.batch_id = ?"
        params: list = [batch_id]
        if q:
            where += " AND (m.original_order_no LIKE ? OR m.central_order_no LIKE ? OR o.customer_name LIKE ?)"
            like = f"%{q}%"
            params.extend([like, like, like])
        total_map = con.execute(
            f"SELECT COUNT(*) c FROM number_mappings m JOIN orders o ON o.id=m.order_id {where}",
            params,
        ).fetchone()["c"]
        total_pages = max(1, (total_map + PAGE_SIZE_BATCH_MAPPINGS - 1) // PAGE_SIZE_BATCH_MAPPINGS)
        page = min(page, total_pages)
        rows = con.execute(
            f"""SELECT m.id, m.store_code, m.original_order_no, m.central_order_no,
                       m.renumbered, m.created_at AS mapped_at, m.order_id,
                       o.customer_name, o.total_amount, o.status AS order_status,
                       (SELECT COUNT(*) FROM order_items oi WHERE oi.order_id = m.order_id) AS line_count
                FROM number_mappings m
                JOIN orders o ON o.id = m.order_id
                {where}
                ORDER BY m.id
                LIMIT ? OFFSET ?""",
            (*params, PAGE_SIZE_BATCH_MAPPINGS, (page - 1) * PAGE_SIZE_BATCH_MAPPINGS),
        ).fetchall()
    finally:
        con.close()
    return render_template(
        "batch.html",
        batch=batch, mappings=rows, page=page, total_pages=total_pages,
        total_map=total_map, q=q, reused=request.args.get("reused") == "1",
    )


@bp.route("/batches/<int:batch_id>/status")
def batch_status(batch_id: int):
    con = connect(settings.db_path)
    try:
        batch = con.execute("SELECT * FROM merge_batches WHERE id=?", (batch_id,)).fetchone()
        if batch is None:
            return jsonify({"found": False}), 404
        return jsonify({"found": True, "batch": dict(batch)})
    finally:
        con.close()


# ---------------------------------------------------------------- 客服查单

@bp.route("/lookup")
def lookup_page():
    store_code = request.args.get("store_code", "").strip()
    original_no = request.args.get("original_no", "").strip()
    result = None
    items: list = []
    if store_code and original_no:
        result = lookup_mapping(settings.db_path, store_code, original_no)
        if result is not None:
            _, items, _ = get_order_detail(settings.db_path, result["order_id"])
    stores = query_all(
        settings.db_path,
        "SELECT store_code, store_name FROM stores ORDER BY store_code",
    )
    return render_template(
        "lookup.html",
        result=result, items=items, store_code=store_code, original_no=original_no,
        stores=stores, searched=bool(store_code and original_no),
    )


@bp.route("/api/lookup")
def api_lookup():
    store_code = request.args.get("store_code", "").strip()
    original_no = request.args.get("original_no", "").strip()
    if not store_code or not original_no:
        return jsonify({"found": False, "error": "需要 store_code 与 original_no 参数"}), 400
    row = lookup_mapping(settings.db_path, store_code, original_no)
    if row is None:
        return jsonify({"found": False, "store_code": store_code, "original_order_no": original_no}), 404
    return jsonify({"found": True, "mapping": dict(row)})


# ---------------------------------------------------------------- 中心开单 / 任务

@bp.route("/orders/new")
def order_new():
    return render_template("order_new.html")


@bp.route("/orders", methods=["GET"])
def orders_list():
    q = request.args.get("q", "").strip()
    source = request.args.get("source", "").strip()
    page = max(1, request.args.get("page", 1, type=int))
    where = "WHERE 1=1"
    params: list = []
    if q:
        where += " AND (o.order_no LIKE ? OR o.original_order_no LIKE ? OR o.customer_name LIKE ? OR o.store_code LIKE ?)"
        like = f"%{q}%"
        params.extend([like, like, like, like])
    if source in ("central", "merged"):
        where += " AND o.source = ?"
        params.append(source)
    con = connect(settings.db_path)
    try:
        total = con.execute(f"SELECT COUNT(*) c FROM orders o {where}", params).fetchone()["c"]
        total_pages = max(1, (total + PAGE_SIZE_ORDERS - 1) // PAGE_SIZE_ORDERS)
        page = min(page, total_pages)
        rows = con.execute(
            f"""SELECT o.*,
                       (SELECT COUNT(*) FROM order_items oi WHERE oi.order_id=o.id) AS line_count
                FROM orders o {where}
                ORDER BY o.id DESC LIMIT ? OFFSET ?""",
            (*params, PAGE_SIZE_ORDERS, (page - 1) * PAGE_SIZE_ORDERS),
        ).fetchall()
    finally:
        con.close()
    return render_template(
        "orders.html", orders=rows, page=page, total_pages=total_pages,
        total=total, q=q, source=source,
    )


@bp.route("/orders", methods=["POST"])
def order_create():
    names = request.form.getlist("item_product_name")
    skus = request.form.getlist("item_sku")
    qtys = request.form.getlist("item_quantity")
    prices = request.form.getlist("item_unit_price")
    items = []
    for i in range(len(names)):
        items.append(
            {
                "product_name": names[i] if i < len(names) else "",
                "sku": skus[i] if i < len(skus) else "",
                "quantity": qtys[i] if i < len(qtys) else "",
                "unit_price": prices[i] if i < len(prices) else "",
            }
        )
    payload = {
        "order_no": request.form.get("order_no", "").strip(),
        "customer_name": request.form.get("customer_name", "").strip(),
        "contact": request.form.get("contact", "").strip(),
        "remark": request.form.get("remark", "").strip(),
        "items": items,
    }
    job = current_app.queue.enqueue("create_order", payload)  # type: ignore[attr-defined]
    return redirect(url_for("main.job_detail", job_uuid=job["job_uuid"]))


@bp.route("/orders/<int:order_id>")
def order_detail(order_id: int):
    order, items, mapping = get_order_detail(settings.db_path, order_id)
    if order is None:
        abort(404)
    return render_template("order_detail.html", order=order, items=items, mapping=mapping)


@bp.route("/jobs/<job_uuid>")
def job_detail(job_uuid: str):
    job = get_job(settings.db_path, job_uuid)
    if job is None:
        abort(404)
    return render_template("job.html", job=job, result=_safe_json(job["result"]))


@bp.route("/jobs/<job_uuid>/status")
def job_status(job_uuid: str):
    job = get_job(settings.db_path, job_uuid)
    if job is None:
        return jsonify({"found": False}), 404
    data = dict(job)
    data["result_obj"] = _safe_json(job["result"])
    data["payload_obj"] = _safe_json(job["payload"])
    return jsonify({"found": True, "job": data})


@bp.route("/api/queue")
def api_queue():
    con = connect(settings.db_path)
    try:
        counts = {
            s: con.execute("SELECT COUNT(*) c FROM jobs WHERE status=?", (s,)).fetchone()["c"]
            for s in ("queued", "running", "succeeded", "failed")
        }
    finally:
        con.close()
    order_worker = getattr(current_app.queue, "is_worker_alive", lambda: False)()  # type: ignore[attr-defined]
    pipeline = current_app.pipeline  # type: ignore[attr-defined]
    return jsonify({
        "order_worker_alive": order_worker,
        "worker_alive": order_worker,  # 兼容旧自测脚本
        "pipeline_alive": getattr(pipeline, "is_alive", lambda: False)(),
        "counts": counts,
        "pipeline": getattr(pipeline, "counts", dict)(),
    })


@bp.route("/api/health")
def health():
    con = connect(settings.db_path)
    try:
        con.execute("SELECT 1").fetchone()
    finally:
        con.close()
    worker = getattr(current_app.queue, "is_worker_alive", lambda: False)()  # type: ignore[attr-defined]
    pipeline_alive = getattr(current_app.pipeline, "is_alive", lambda: False)()  # type: ignore[attr-defined]
    return jsonify({"ok": True, "worker_alive": worker, "pipeline_alive": pipeline_alive})


# ---------------------------------------------------------------- 错误页

@bp.app_errorhandler(404)
def not_found(_exc):
    return render_template("error.html", code=404, message="页面或资源不存在。"), 404


def _safe_json(text: str) -> dict:
    try:
        return json.loads(text or "{}")
    except (ValueError, TypeError):
        return {}

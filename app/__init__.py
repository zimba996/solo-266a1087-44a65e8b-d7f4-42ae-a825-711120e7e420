"""Flask 应用工厂：装配配置、中心库、队列 worker 与路由。"""
from __future__ import annotations

import atexit
import logging

from flask import Flask

from .config import settings
from .db import init_db
from .queue import JobQueue
from .seed import seed_demo_central
from .services import handle_create_order, handle_merge

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


def create_app() -> Flask:
    app = Flask(__name__)
    app.secret_key = settings.secret_key
    app.config["MAX_CONTENT_LENGTH"] = settings.max_content_length
    app.config["SETTINGS"] = settings

    settings.db_path.parent.mkdir(parents=True, exist_ok=True)
    settings.upload_dir.mkdir(parents=True, exist_ok=True)

    init_db(settings.db_path)

    queue = JobQueue(settings.db_path)
    queue.register(
        "create_order",
        lambda payload, job: handle_create_order(settings.db_path, payload, job, prefix=settings.order_prefix),
    )
    queue.register("merge", lambda payload, job: handle_merge(settings.db_path, payload, job))
    app.queue = queue  # type: ignore[attr-defined]

    if settings.seed_demo:
        seed_demo_central(settings.db_path)

    if settings.run_worker:
        queue.start()
        atexit.register(queue.stop)

    from .routes import bp
    app.register_blueprint(bp)

    @app.template_filter("money")
    def money(value: object) -> str:
        try:
            return f"{float(value or 0):,.2f}"
        except (TypeError, ValueError):
            return "0.00"

    @app.context_processor
    def inject_globals() -> dict:
        return {"app_name": "门店订单合库台"}

    return app

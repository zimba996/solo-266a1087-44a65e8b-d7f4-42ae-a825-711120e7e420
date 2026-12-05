"""Flask 应用工厂：装配配置、中心库、开单队列与合库两阶段流水线。"""
from __future__ import annotations

import atexit
import logging

from flask import Flask

from .config import settings
from .db import init_db
from .pipeline import MergePipeline
from .queue import JobQueue
from .seed import seed_demo_central
from .services import handle_create_order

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

    # 中心开单专用 FIFO 通道：短事务，不再被分库慢校验阻塞
    queue = JobQueue(settings.db_path)
    queue.register(
        "create_order",
        lambda payload, job: handle_create_order(settings.db_path, payload, job, prefix=settings.order_prefix),
    )
    app.queue = queue  # type: ignore[attr-defined]

    # 合库两阶段流水线：并发只读校验 + 按登记顺序串行入库
    pipeline = MergePipeline(
        settings.db_path, validate_workers=settings.validate_workers
    )
    app.pipeline = pipeline  # type: ignore[attr-defined]

    if settings.seed_demo:
        seed_demo_central(settings.db_path)

    if settings.run_worker:
        queue.start()
        pipeline.start()
        atexit.register(queue.stop)
        atexit.register(pipeline.stop)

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

"""全局配置：全部可通过环境变量覆盖，便于 Docker Compose 与自测使用独立数据目录。"""
from __future__ import annotations

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent


class Settings:
    def __init__(self) -> None:
        self.db_path: Path = Path(
            os.environ.get("CENTRAL_DB", str(BASE_DIR / "data" / "central.db"))
        )
        self.upload_dir: Path = Path(
            os.environ.get("UPLOAD_DIR", str(BASE_DIR / "data" / "uploads"))
        )
        self.max_upload_mb: int = int(os.environ.get("MAX_UPLOAD_MB", "64"))
        self.max_content_length: int = self.max_upload_mb * 1024 * 1024
        # 首次启动是否写入中心演示订单（Docker Compose 默认开）
        self.seed_demo: bool = os.environ.get("SEED_DEMO", "0") == "1"
        # 是否在 Web 进程内启动后台队列线程（自测可关闭后手动 drain）
        self.run_worker: bool = os.environ.get("RUN_QUEUE_WORKER", "1") == "1"
        # 中心自动单号前缀
        self.order_prefix: str = os.environ.get("ORDER_NO_PREFIX", "C")
        self.secret_key: str = os.environ.get("SECRET_KEY", "store-merge-dev-secret")


settings = Settings()

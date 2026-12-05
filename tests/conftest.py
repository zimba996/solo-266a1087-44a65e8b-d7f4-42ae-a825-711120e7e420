"""pytest 公共夹具：每个测试使用独立临时中心库与上传目录，队列同步 drain。"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app import create_app
from app.config import settings
from app.samplegen import write_simple_branch


@pytest.fixture
def paths(tmp_path, monkeypatch):
    db_path = tmp_path / "data" / "central.db"
    upload_dir = tmp_path / "uploads"
    upload_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(settings, "db_path", db_path)
    monkeypatch.setattr(settings, "upload_dir", upload_dir)
    monkeypatch.setattr(settings, "run_worker", False)
    monkeypatch.setattr(settings, "seed_demo", False)
    monkeypatch.setattr(settings, "order_prefix", "C")
    return tmp_path, db_path, upload_dir


@pytest.fixture
def app(paths):
    application = create_app()
    yield application
    application.queue.stop()
    application.pipeline.stop()


@pytest.fixture
def client(app):
    return app.test_client()


@pytest.fixture
def branch_file(tmp_path):
    created: list[Path] = []

    def _make(name: str = "branch.db", order_nos: list[str] | None = None,
              store_code: str = "ST-T", products_per_order: int = 1) -> Path:
        p = tmp_path / name
        write_simple_branch(
            p,
            store_code=store_code,
            store_name=f"测试门店-{store_code}",
            order_nos=order_nos or ["T-1", "T-2"],
            products_per_order=products_per_order,
        )
        created.append(p)
        return p

    return _make


def upload_branch(client, path: Path, store_code: str = "ST-T", store_name: str = "测试门店") -> tuple[int, str]:
    with open(path, "rb") as fh:
        resp = client.post(
            "/merge/upload",
            data={
                "store_code": store_code,
                "store_name": store_name,
                "branch_file": (fh, Path(path).name),
            },
            content_type="multipart/form-data",
        )
    assert resp.status_code == 302, resp.data.decode()
    location = resp.headers["Location"]
    batch_id = int(location.rstrip("/").split("/batches/")[1].split("?")[0])
    return batch_id, location


def run_queue(app) -> int:
    """同步驱动“中心开单队列 + 合库两阶段流水线”到静止，返回处理的开单任务数。"""
    jobs = app.queue.drain()
    app.pipeline.drain()
    return jobs


def run_pipeline(app) -> dict:
    return app.pipeline.drain()


def batch_status(client, batch_id: int) -> dict:
    resp = client.get(f"/batches/{batch_id}/status")
    assert resp.status_code == 200
    return resp.get_json()["batch"]


def job_status(client, job_uuid: str) -> dict:
    resp = client.get(f"/jobs/{job_uuid}/status")
    assert resp.status_code == 200
    return resp.get_json()["job"]

#!/usr/bin/env python3
"""生成仓库自带的演示分库样例到 samples/。

用法：
    python scripts/make_samples.py            # 生成 3 个演示分库
    python scripts/make_samples.py --stress /tmp/stress.db --orders 20000
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.samplegen import (
    write_demo_orphan_bad,
    write_demo_store_01,
    write_demo_store_02,
    write_stress_branch,
)


def main() -> int:
    parser = argparse.ArgumentParser(description="生成门店分库演示样例")
    parser.add_argument("--out-dir", default=str(Path(__file__).resolve().parent.parent / "samples"))
    parser.add_argument("--stress", help="额外生成压测大分库到指定路径")
    parser.add_argument("--orders", type=int, default=20000, help="压测分库订单数")
    args = parser.parse_args()

    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)

    targets = [
        ("branch_store_01.db", write_demo_store_01),
        ("branch_store_02.db", write_demo_store_02),
        ("branch_bad_orphan.db", write_demo_orphan_bad),
    ]
    for name, fn in targets:
        path = out / name
        fn(path)
        print(f"generated {path} ({path.stat().st_size} bytes)")

    if args.stress:
        p = write_stress_branch(args.stress, "ST-STRESS", order_count=args.orders)
        print(f"generated stress branch {p} ({p.stat().st_size} bytes, {args.orders} orders)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

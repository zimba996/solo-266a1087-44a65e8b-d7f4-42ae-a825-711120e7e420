# 演示分库样例

这些 `.db` 是用 `scripts/make_samples.py`（基于 `app/samplegen.py`）生成的门店独立订单库，
**每个文件只含 `orders`（订单）与 `order_items`（明细）两张用户表**，可直接在网页“合库上传”中选择。

| 文件 | 门店编码 | 内容 | 演示点 |
| --- | --- | --- | --- |
| `branch_store_01.db` | `ST01` 城南旗舰店 | 21 张订单、37 条明细 | 含原单号 `SO-1001`，与 Compose 首次启动写入的中心演示单重号 → 换号为 `SO-1001-ST01` |
| `branch_store_02.db` | `ST02` 城北万达店 | 16 张订单、37 条明细 | 含重号 `SO-1002` → 换号为 `SO-1002-ST02` |
| `branch_bad_orphan.db` | `ST03` 东郊便民店 | 3 张订单、7 条明细 | 其中 2 条明细引用不存在的原单号 `ST03-GHOST-9` → 合库失败，订单/明细/对照全部回滚 |

## 典型演示流程（Docker Compose）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

1. 首页上传 `samples/branch_store_01.db`，门店编码填 `ST01`；
2. 批次页轮询到“已完成”：21 单迁入、1 张换号；在对照表搜索 `SO-1001` 可见
   `SO-1001 → SO-1001-ST01`；
3. 打开“客服查单”，输入门店 `ST01` + 原单号 `SO-1001`，可查到换号后的中心订单与 3 条明细；
4. 上传 `branch_bad_orphan.db`（门店 `ST03`）→ 批次失败并提示孤儿明细，查单为空；
5. 再次上传 `branch_store_01.db`（同门店同文件）→ 直接回到批次 #1，提示首次记录，无重复迁入；
6. 合库进行中可在“中心开单”页提交订单，任务页显示真实等待时长。

> 本地不用 Docker 时：`pip install -r requirements.txt` 后
> `SEED_DEMO=1 python run.py`，访问 http://127.0.0.1:5000 ，效果相同。

## 重新生成 / 压测样例

```bash
python scripts/make_samples.py                         # 重新生成上面三个文件
python scripts/make_samples.py --stress /tmp/stress.db --orders 30000
```

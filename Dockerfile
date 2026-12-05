FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=Asia/Shanghai

WORKDIR /app

# 先装依赖，利用层缓存
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 复制应用与演示样例
COPY . .

RUN mkdir -p /app/data/uploads

ENV CENTRAL_DB=/app/data/central.db \
    UPLOAD_DIR=/app/data/uploads \
    SEED_DEMO=1 \
    RUN_QUEUE_WORKER=1 \
    ORDER_NO_PREFIX=C \
    PORT=8000

EXPOSE 8000

# 单 worker + 多线程：同一进程内运行
#   - 中心开单 FIFO 队列线程（短事务，不被分库校验阻塞）；
#   - 合库校验线程池（并发只读校验，可乱序完成）；
#   - 合库入库协调线程（严格按批次登记顺序串行提交）。
# 因此不要把 WEB_CONCURRENCY 调到 >1；持久化在挂载数据卷中的 jobs/merge_batches
# 表保证重启后恢复。
CMD ["gunicorn", "-w", "1", "-k", "gthread", "--threads", "8", \
     "-b", "0.0.0.0:8000", "--timeout", "300", "--access-logfile", "-", \
     "wsgi:app"]

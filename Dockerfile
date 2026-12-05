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

# 单 worker + 多线程：后台队列线程在同一进程内串行处理合库与开单，
# 保证 SQLite 写路径串行、排队语义确定。
CMD ["gunicorn", "-w", "1", "-k", "gthread", "--threads", "8", \
     "-b", "0.0.0.0:8000", "--timeout", "120", "--access-logfile", "-", \
     "wsgi:app"]

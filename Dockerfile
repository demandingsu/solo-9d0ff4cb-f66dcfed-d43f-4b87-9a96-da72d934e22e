FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY app ./app
COPY scripts ./scripts

RUN mkdir -p /data/uploads
ENV WALPROBE_UPLOAD_DIR=/data/uploads
VOLUME ["/data/uploads"]

EXPOSE 8000
# 单进程单线程：同一时刻只跑一次核对，满足 32 MiB 峰值增量约束
CMD ["python", "-m", "flask", "--app", "app.wsgi:app", "run", "--host", "0.0.0.0", "--port", "8000", "--without-threads"]

FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py ./
COPY archive_store.py ./
COPY templates ./templates
COPY static ./static

# 档案数据目录（compose 用命名卷挂载到这里；不挂载时应用也能写此目录）
RUN mkdir -p /data

EXPOSE 5000

# 抓取线程在容器内访问自身的指标地址
ENV SCRAPE_URL=http://127.0.0.1:5000/metrics
CMD ["python", "app.py"]

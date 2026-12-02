FROM python:3.12-slim

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

EXPOSE 8000 8001

# 默认起跑压测服务；样例服务由 compose 里覆盖 command 启动
CMD ["uvicorn", "app.loadgen.main:app", "--host", "0.0.0.0", "--port", "8000"]

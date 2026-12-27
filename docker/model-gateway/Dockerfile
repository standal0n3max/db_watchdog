# model-gateway: единственная точка, где живёт ключ активного источника.
# Подключён одновременно к внешней сети и к внутренней сети задач.
# Task-container получает только внутренний адрес и не видит ключ.

FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /app

RUN pip install --no-cache-dir "httpx==0.28.1" "uvicorn==0.54.0" "starlette==1.10.0"

COPY docker/model-gateway/gateway.py /app/gateway.py

EXPOSE 8080
# Ключ приходит в рантайме (OPENROUTER_API_KEY или OPENCODE_API_KEY), в образ не входит.
CMD ["uvicorn", "gateway:app", "--host", "0.0.0.0", "--port", "8080"]

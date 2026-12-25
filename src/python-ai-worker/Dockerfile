FROM python:3.12-slim

WORKDIR /app
RUN useradd -m -u 10001 workeruser

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ai_worker/ ./ai_worker/

USER workeruser
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "ai_worker.main"]

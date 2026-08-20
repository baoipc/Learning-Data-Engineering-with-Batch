# Container hoa API doc-only, nhe (khong can Spark/Kafka runtime).
# Build:  docker build -t streaming-api ./api
# Chay:   docker run -p 8000:8000 -v $(pwd)/sink:/app/sink streaming-api
FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .

ENV PIPELINE_DB_PATH=/app/sink/pipeline_results.db

EXPOSE 8000

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]

FROM python:3.11-slim

WORKDIR /app

COPY anomaly_detector/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy shared auth module so `from shared.auth import require_api_key` works
COPY shared ./shared

COPY anomaly_detector/main.py .

EXPOSE 8003
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8003"]

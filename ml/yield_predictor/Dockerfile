FROM python:3.11-slim

WORKDIR /app

COPY yield_predictor/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy shared auth module so `from shared.auth import require_api_key` works
COPY shared ./shared

COPY yield_predictor/main.py .

EXPOSE 8001
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8001"]

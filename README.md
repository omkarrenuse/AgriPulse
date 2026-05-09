# AgriPulse

Smart farm intelligence platform. Real-time sensor data pipeline
with Go concurrency, Python data engineering, and React UI.

## Architecture

```
Python simulator  →  Kafka (Redpanda)  →  Go worker pool  →  TimescaleDB
                                                ↓
                                        WebSocket hub  →  React dashboard
                                                ↓
                                        Python ML (FastAPI)
                                                ↓
                              Yield Predictor · Price Forecaster · Anomaly Detector

Airflow DAGs  →  OpenWeather API · Agmarknet · NASA NDVI  →  TimescaleDB
```

**Python** — sensor simulation, Airflow DAGs, ML microservices (XGBoost, AutoARIMA, Isolation Forest)
**Go**     — Kafka consumer pool, WebSocket hub, alert engine, REST API, JWT auth
**React**  — live sensor charts, yield forecast, market price forecast, anomaly detection, admin panel

---

## Quick start

### 1. Start infrastructure

```bash
sudo docker compose up -d
# Starts: TimescaleDB, Redpanda (Kafka), Redis, Airflow, ML services
# Wait ~60s for all services to be healthy
```

### 2. Run the Python simulator

```bash
cd simulator
python3 -m venv venv
source venv/bin/activate
pip install confluent-kafka
python3 simulator.py
# [INFO] AgriPulse simulator started — 10 farms, 5s interval
```

### 3. Run the Go server

```bash
go mod tidy
go run main.go
# [MAIN] HTTP server listening on :8080
```

### 4. Run the React frontend

```bash
cd frontend
nvm use 20        # requires Node 20+
npm install
npm run dev
# http://localhost:5173
```

---

## Login credentials

Register these accounts on first run (or after wiping the DB volume):

```bash
# Admin
curl -X POST http://localhost:8080/api/v1/auth/register \
  -H "Content-Type: application/json" \
  -d '{"email":"admin@agripulse.com","name":"Admin","password":"admin1234","role":"admin"}'

# Farmer
curl -X POST http://localhost:8080/api/v1/auth/register \
  -H "Content-Type: application/json" \
  -d '{"email":"ravi@sharma.farm","name":"Ravi Sharma","password":"farmer1234","role":"farmer"}'

# Analyst
curl -X POST http://localhost:8080/api/v1/auth/register \
  -H "Content-Type: application/json" \
  -d '{"email":"analyst@agripulse.com","name":"Data Analyst","password":"analyst1234","role":"analyst"}'

# Assign farms to farmer
sudo docker exec -it agripulse-db psql -U agripulse -d agripulse -c \
  "UPDATE farms SET owner_id = (SELECT id FROM users WHERE email='ravi@sharma.farm') \
   WHERE id IN ('FARM-001','FARM-002','FARM-003');"
```

| Role     | Email                    | Password     | Access                        |
|----------|--------------------------|--------------|-------------------------------|
| Admin    | admin@agripulse.com      | admin1234    | All farms + Admin Panel       |
| Analyst  | analyst@agripulse.com    | analyst1234  | All farms (read-only)         |
| Farmer   | ravi@sharma.farm         | farmer1234   | FARM-001, FARM-002, FARM-003  |

---

## Service URLs

| Service            | URL                        | Credentials   |
|--------------------|----------------------------|---------------|
| React dashboard    | http://localhost:5173      | see above     |
| Go REST API        | http://localhost:8080      | JWT Bearer    |
| Airflow UI         | http://localhost:8081      | admin / admin |
| Kafka Console      | http://localhost:8082      | —             |
| Yield Predictor    | http://localhost:8001      | —             |
| Price Forecaster   | http://localhost:8002      | —             |
| Anomaly Detector   | http://localhost:8003      | —             |

---

## Environment variables

| Variable               | Default                                                  |
|------------------------|----------------------------------------------------------|
| `DATABASE_URL`         | `postgres://agripulse:secret@localhost:5432/agripulse`   |
| `KAFKA_BOOTSTRAP`      | `localhost:9092`                                         |
| `PORT`                 | `8080`                                                   |
| `JWT_SECRET`           | `agripulse-dev-secret-change-in-production`              |
| `YIELD_PREDICTOR_URL`  | `http://localhost:8001`                                  |
| `PRICE_FORECASTER_URL` | `http://localhost:8002`                                  |
| `ANOMALY_DETECTOR_URL` | `http://localhost:8003`                                  |
| `OPENWEATHER_API_KEY`  | set in Airflow Variables                                 |

---

## Key files

```
agripulse/
├── main.go                              # Go entry point — router, auth, ML proxy
├── internal/
│   ├── auth/auth.go                     # JWT auth service
│   ├── auth/middleware.go               # Gin JWT middleware + RBAC
│   ├── worker/pool.go                   # Kafka consumer + 50-goroutine worker pool
│   └── hub/hub.go                       # WebSocket broadcast hub
├── ml/
│   ├── yield_predictor/main.py          # XGBoost yield prediction FastAPI
│   ├── price_forecaster/main.py         # AutoARIMA price forecast FastAPI
│   └── anomaly_detector/main.py         # Isolation Forest anomaly detection FastAPI
├── dags/
│   ├── weather_dag.py                   # Hourly OpenWeather API ingestion
│   ├── market_prices_dag.py             # Daily Agmarknet price ingestion
│   └── ndvi_dag.py                      # Weekly NASA NDVI crop health
├── simulator/simulator.py               # Python sensor simulator → Kafka
├── frontend/src/
│   ├── components/Dashboard.jsx         # Main dashboard layout
│   ├── components/YieldForecast.jsx     # XGBoost yield prediction card
│   ├── components/PriceForecast.jsx     # AutoARIMA price chart + table
│   ├── components/AnomalyPanel.jsx      # Isolation Forest anomaly list
│   └── components/AdminPanel.jsx        # Farm + user management (admin only)
├── schema.sql                           # TimescaleDB hypertable schema
├── scripts/test_ml_services.sh          # 44-test ML integration test suite
└── docker-compose.yml                   # Full local dev stack
```

---

## Role-based access

| Feature                  | Admin | Analyst | Farmer      |
|--------------------------|-------|---------|-------------|
| View farms               | All   | All     | Own only    |
| Live sensor data         | ✅    | ✅      | Own only    |
| Yield forecast           | ✅    | ✅      | Own only    |
| Price forecast           | ✅    | ✅      | ✅          |
| Anomaly detection        | ✅    | ✅      | Own only    |
| Admin panel (manage)     | ✅    | ❌      | ❌          |
| Add / edit / delete farms| ✅    | ❌      | ❌          |
| Assign farms to users    | ✅    | ❌      | ❌          |

---

## How the Go concurrency works

```
Kafka topic
    │
    ▼
Consumer loop (1 goroutine)
    │  non-blocking send
    ▼
jobCh (buffered channel, capacity = workers × 4)
    │
    ├── worker goroutine 1  ─┐
    ├── worker goroutine 2   ├── evaluateRules() → alertCh → WebSocket hub
    ├── ...                  │
    └── worker goroutine 50 ─┘
                             │
                             └── batchWriter → TimescaleDB (every 5s or 100 rows)
```

Each goroutine pulls from `jobCh` independently — no mutexes, no shared state.
The hub goroutine owns the clients map exclusively via channels.
Total overhead for 50 goroutines: ~200KB RAM.

---

## ML microservices

| Service           | Model            | Input                        | Output                        |
|-------------------|------------------|------------------------------|-------------------------------|
| Yield Predictor   | XGBoost          | 30d sensor + weather history | Predicted yield (t/ha)        |
| Price Forecaster  | AutoARIMA        | Market price history         | 7-day price forecast          |
| Anomaly Detector  | Isolation Forest | Recent sensor readings       | Anomaly flags + explanations  |

---

## Airflow DAG schedules

| DAG                   | Schedule         | UTC          | IST           |
|-----------------------|------------------|--------------|---------------|
| `weather_hourly`      | Every hour       | :00 each hour| Every hour    |
| `market_prices_daily` | Daily            | 8:00 AM      | 1:30 PM       |
| `ndvi_weekly`         | Every Monday     | 6:00 AM      | 11:30 AM      |

All times are UTC internally. Airflow UI is at http://localhost:8081 (admin / admin).

To trigger a DAG manually:
```bash
sudo docker exec agripulse-airflow-scheduler airflow dags trigger weather_hourly
sudo docker exec agripulse-airflow-scheduler airflow dags trigger market_prices_daily
sudo docker exec agripulse-airflow-scheduler airflow dags trigger ndvi_weekly
```

---

## Running tests

```bash
# Phase 4 ML integration tests (44 tests)
bash scripts/test_ml_services.sh
```

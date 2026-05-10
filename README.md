# AgriPulse

Smart farm intelligence platform for Indian farmers. Real-time sensor monitoring, ML-powered predictions, and market insights — built with Go, Python, and React.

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
**Go**     — Kafka consumer pool, WebSocket hub, alert engine, REST API, JWT auth, request logging  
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
| Yield Predictor    | http://localhost:8001/docs | —             |
| Price Forecaster   | http://localhost:8002/docs | —             |
| Anomaly Detector   | http://localhost:8003/docs | —             |

Each ML service exposes Swagger UI at `/docs` and ReDoc at `/redoc`.

---

## Environment variables

| Variable               | Default                                                  | Notes                              |
|------------------------|----------------------------------------------------------|------------------------------------|
| `DATABASE_URL`         | `postgres://agripulse:secret@localhost:5432/agripulse`   |                                    |
| `KAFKA_BOOTSTRAP`      | `localhost:9092`                                         |                                    |
| `PORT`                 | `8080`                                                   |                                    |
| `JWT_SECRET`           | `agripulse-dev-secret-change-in-production`              | **Change in production**           |
| `ML_API_KEY`           | *(unset = auth disabled)*                                | Set to secure ML service endpoints |
| `YIELD_PREDICTOR_URL`  | `http://localhost:8001`                                  |                                    |
| `PRICE_FORECASTER_URL` | `http://localhost:8002`                                  |                                    |
| `ANOMALY_DETECTOR_URL` | `http://localhost:8003`                                  |                                    |
| `OPENWEATHER_API_KEY`  | set in Airflow Variables                                 | Free tier from openweathermap.org  |

---

## Key files

```
agripulse/
├── main.go                              # Go entry point — router, auth, ML proxy, alerts REST
├── internal/
│   ├── auth/auth.go                     # JWT auth service (bcrypt + HS256)
│   ├── auth/middleware.go               # Gin JWT middleware + RBAC
│   ├── middleware/logger.go             # Structured JSON request logger (slog)
│   ├── middleware/validate.go           # Input validation helpers (farm ID, hours, commodity)
│   ├── mlauth/mlauth.go                 # Shared ML API key constant
│   ├── worker/pool.go                   # Kafka consumer + 50-goroutine worker pool
│   │                                    #   alert cooldown tracker (5 min per farm+rule)
│   │                                    #   farm name cache + DB persistence for alerts
│   └── hub/hub.go                       # WebSocket broadcast hub
├── ml/
│   ├── shared/auth.py                   # Shared FastAPI API key dependency
│   ├── yield_predictor/main.py          # XGBoost yield prediction FastAPI
│   ├── price_forecaster/main.py         # AutoARIMA price forecast FastAPI
│   └── anomaly_detector/main.py         # Isolation Forest anomaly detection FastAPI
├── dags/
│   ├── weather_dag.py                   # Hourly OpenWeather API ingestion
│   ├── market_prices_dag.py             # Daily Agmarknet price ingestion
│   └── ndvi_dag.py                      # Weekly NASA NDVI crop health
├── simulator/simulator.py               # Python sensor simulator → Kafka (10 farms, 5s)
├── frontend/src/
│   ├── components/Dashboard.jsx         # Main dashboard — loads persisted alerts on mount
│   ├── components/AlertPanel.jsx        # Active alerts with farm name + cooldown-aware display
│   ├── components/YieldForecast.jsx     # XGBoost yield prediction card
│   ├── components/PriceForecast.jsx     # AutoARIMA price chart + table
│   ├── components/AnomalyPanel.jsx      # Isolation Forest anomaly list
│   └── components/AdminPanel.jsx        # Farm + user management (admin only)
├── schema.sql                           # TimescaleDB hypertable schema + alerts table
└── docker-compose.yml                   # Full local dev stack (10 services)
```

---

## Alert system

Alerts are evaluated on every sensor reading by the Go worker pool against 7 rules:

| Rule            | Condition                  | Level    |
|-----------------|----------------------------|----------|
| `drought`       | soil moisture < 20%        | CRITICAL |
| `low_moisture`  | soil moisture < 35%        | WARNING  |
| `waterlogged`   | soil moisture > 88%        | CRITICAL |
| `heat_stress`   | temperature > 40°C         | WARNING  |
| `frost_risk`    | temperature < 2°C          | CRITICAL |
| `acid_soil`     | soil pH < 5.5              | WARNING  |
| `alkaline_soil` | soil pH > 8.0              | WARNING  |

**Cooldown:** each `(farm, rule)` pair is suppressed for **5 minutes** after firing (wall clock). Multiple farms can trigger the same rule simultaneously — the cooldown is per-farm.

**Persistence:** every fired alert is written to the `alerts` table in TimescaleDB. On page load the dashboard fetches the last 24 hours of alerts via `GET /api/v1/farms/:id/alerts` so alerts are visible even after a browser reload during the cooldown window.

**Farm names:** alerts carry the human-readable farm name (e.g. "Sharma Farm") resolved from the DB with an in-memory cache, so the UI never shows raw IDs.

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

## API endpoints

All protected routes require `Authorization: Bearer <token>`.

```
POST /api/v1/auth/register          — create account
POST /api/v1/auth/login             — get JWT token
GET  /api/v1/health                 — service health + WS client count

GET  /api/v1/farms                  — list farms (role-filtered)
GET  /api/v1/farms/:id/latest       — latest sensor reading
GET  /api/v1/farms/:id/history      — 15-min bucketed history (?hours=1–168)
GET  /api/v1/farms/:id/alerts       — recent alerts last 24h (max 50)

POST /api/v1/farms/:id/yield-forecast   — proxy → yield predictor
POST /api/v1/ml/price-forecast          — proxy → price forecaster
POST /api/v1/farms/:id/anomalies        — proxy → anomaly detector (?hours=1–168)
GET  /api/v1/ml/health                  — check all ML service health

GET  /api/v1/admin/users                        — list users (admin)
POST /api/v1/admin/farms                        — create farm (admin)
PUT  /api/v1/admin/farms/:id                    — update farm (admin)
DELETE /api/v1/admin/farms/:id                  — delete farm (admin)
PUT  /api/v1/admin/users/:id/assign-farm        — assign farms to user (admin)

GET  /ws?token=<jwt>&farm_id=<id>   — WebSocket live feed
```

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
    ├── worker goroutine 2   ├── evaluateRules() → cooldown check → alertCh → WebSocket hub
    ├── ...                  │                                    → persistAlert() → DB
    └── worker goroutine 50 ─┘
                             │
                             └── batchWriter → TimescaleDB (every 5s or 50 rows)
```

Each goroutine pulls from `jobCh` independently — no mutexes on the hot path.  
The hub goroutine owns the clients map exclusively via channels (no mutex needed).  
Total overhead for 50 goroutines: ~200KB RAM.

---

## ML microservices

| Service           | Model            | Input                        | Output                        | Port |
|-------------------|------------------|------------------------------|-------------------------------|------|
| Yield Predictor   | XGBoost          | 30d sensor + weather history | Predicted yield (t/ha)        | 8001 |
| Price Forecaster  | AutoARIMA        | Market price history         | 7-day price forecast + CI     | 8002 |
| Anomaly Detector  | Isolation Forest | Recent sensor readings       | Anomaly flags + explanations  | 8003 |

All services:
- Require `X-ML-API-Key` header when `ML_API_KEY` env var is set (skipped in dev)
- Return JSON errors on all failure paths — no plain-text 500s
- Expose Swagger UI at `/docs`

---

## Airflow DAG schedules

| DAG                   | Schedule     | UTC        | IST        | Retries | Backoff         |
|-----------------------|--------------|------------|------------|---------|-----------------|
| `weather_hourly`      | Every hour   | :00        | Every hour | 3       | 2 min, exp, cap 30 min |
| `market_prices_daily` | Daily        | 8:00 AM    | 1:30 PM    | 3       | 5 min, exp, cap 1 hr   |
| `ndvi_weekly`         | Every Monday | 6:00 AM    | 11:30 AM   | 3       | 10 min, exp, cap 2 hr  |

Trigger manually:
```bash
sudo docker exec agripulse-airflow-scheduler airflow dags trigger weather_hourly
sudo docker exec agripulse-airflow-scheduler airflow dags trigger market_prices_daily
sudo docker exec agripulse-airflow-scheduler airflow dags trigger ndvi_weekly
```

Set Airflow variables at http://localhost:8081 → Admin → Variables:
- `OPENWEATHER_API_KEY` — free key from openweathermap.org
- `AGRIPULSE_DB_URL` — `postgresql+psycopg2://agripulse:secret@db:5432/agripulse`
- `DATAGOVIN_API_KEY` — optional, from data.gov.in (improves Agmarknet rate limits)

---

## Running tests

```bash
# ML integration tests
bash scripts/test_ml_services.sh
```

"""
AgriPulse — Weather DAG
Runs every hour. Fetches current weather from OpenWeather API
for each farm location and writes to weather_events table.

Set these in Airflow UI → Admin → Variables:
  - OPENWEATHER_API_KEY  : your free API key from openweathermap.org
  - AGRIPULSE_DB_URL     : postgresql+psycopg2://agripulse:secret@db:5432/agripulse
"""

from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
import requests
import psycopg2
import psycopg2.extras
import logging

log = logging.getLogger(__name__)

# ── Farm locations (lat/lon for OpenWeather API) ──────────────────────────────
# In production these would be read from the DB farms table
FARM_LOCATIONS = [
    {"farm_id": "FARM-001", "name": "Sharma Farm",  "lat": 30.7333, "lon": 76.7794},  # Punjab
    {"farm_id": "FARM-002", "name": "Patel Fields", "lat": 19.0760, "lon": 72.8777},  # Maharashtra
    {"farm_id": "FARM-003", "name": "Reddy Acres",  "lat": 17.3850, "lon": 78.4867},  # Andhra Pradesh
    {"farm_id": "FARM-004", "name": "Singh Estate", "lat": 26.8467, "lon": 80.9462},  # UP
    {"farm_id": "FARM-005", "name": "Kumar Plots",  "lat": 26.9124, "lon": 75.7873},  # Rajasthan
    {"farm_id": "FARM-006", "name": "Joshi Farm",   "lat": 31.1471, "lon": 75.3412},  # Punjab
    {"farm_id": "FARM-007", "name": "Mehta Fields", "lat": 18.5204, "lon": 73.8567},  # Maharashtra
    {"farm_id": "FARM-008", "name": "Rao Acres",    "lat": 16.5062, "lon": 80.6480},  # Andhra Pradesh
    {"farm_id": "FARM-009", "name": "Verma Estate", "lat": 25.4358, "lon": 81.8463},  # UP
    {"farm_id": "FARM-010", "name": "Gupta Plots",  "lat": 24.5854, "lon": 73.7125},  # Rajasthan
]


def fetch_and_store_weather(**context):
    """Fetch weather for all farms and write to TimescaleDB."""

    api_key = Variable.get("OPENWEATHER_API_KEY", default_var=None)
    db_url  = Variable.get("AGRIPULSE_DB_URL",
                           default_var="postgresql+psycopg2://agripulse:secret@db:5432/agripulse")

    if not api_key:
        raise ValueError("OPENWEATHER_API_KEY Airflow variable not set. "
                         "Go to Admin → Variables and add it.")

    # Convert SQLAlchemy URL to psycopg2 DSN
    dsn = db_url.replace("postgresql+psycopg2://", "postgresql://")

    conn   = psycopg2.connect(dsn)
    cursor = conn.cursor()

    rows_inserted = 0
    errors        = 0

    for farm in FARM_LOCATIONS:
        try:
            # OpenWeather current weather endpoint (free tier)
            url = (
                f"https://api.openweathermap.org/data/2.5/weather"
                f"?lat={farm['lat']}&lon={farm['lon']}"
                f"&appid={api_key}&units=metric"
            )
            resp = requests.get(url, timeout=10)
            resp.raise_for_status()
            data = resp.json()

            # Map OpenWeather condition codes to our schema
            weather_id  = data["weather"][0]["id"]
            condition   = map_condition(weather_id)
            rainfall_mm = data.get("rain", {}).get("1h", 0.0)
            wind_kmh    = data["wind"]["speed"] * 3.6  # m/s → km/h
            uv_index    = 0.0  # UV requires separate API call (pro tier)

            cursor.execute("""
                INSERT INTO weather_events
                    (time, farm_id, condition, rainfall_mm, wind_kmh, uv_index)
                VALUES (%s, %s, %s, %s, %s, %s)
            """, (
                datetime.now(timezone.utc),
                farm["farm_id"],
                condition,
                round(rainfall_mm, 1),
                round(wind_kmh, 1),
                round(uv_index, 1),
            ))
            rows_inserted += 1
            log.info(f"[WEATHER] {farm['farm_id']} {farm['name']}: "
                     f"{condition} rain={rainfall_mm}mm wind={wind_kmh:.1f}km/h")

        except requests.RequestException as e:
            log.error(f"[WEATHER] API error for {farm['farm_id']}: {e}")
            errors += 1
        except Exception as e:
            log.error(f"[WEATHER] DB error for {farm['farm_id']}: {e}")
            errors += 1

    conn.commit()
    cursor.close()
    conn.close()

    log.info(f"[WEATHER] Done. inserted={rows_inserted} errors={errors}")

    # Push metrics to XCom for monitoring
    context["ti"].xcom_push(key="rows_inserted", value=rows_inserted)
    context["ti"].xcom_push(key="errors",        value=errors)

    if errors == len(FARM_LOCATIONS):
        raise RuntimeError("All farm weather fetches failed — check API key")


def map_condition(weather_id: int) -> str:
    """Map OpenWeather condition code to our simplified condition enum."""
    if weather_id >= 200 and weather_id < 300:
        return "storm"
    elif weather_id >= 300 and weather_id < 600:
        return "rain"
    elif weather_id >= 600 and weather_id < 700:
        return "cloudy"   # snow — treating as cloudy for India context
    elif weather_id >= 700 and weather_id < 800:
        return "cloudy"   # atmosphere (fog, haze)
    elif weather_id == 800:
        return "clear"
    else:
        return "cloudy"   # 801-804: partly cloudy → cloudy


# ── DAG definition ─────────────────────────────────────────────────────────────

with DAG(
    dag_id="weather_hourly",
    description="Fetch current weather for all farms from OpenWeather API",
    schedule_interval="0 * * * *",   # every hour at :00
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["agripulse", "weather", "ingestion"],
    default_args={
        "owner":                    "agripulse",
        "retries":                  3,
        # Exponential backoff: retry 1 → 2 min, retry 2 → 4 min, retry 3 → 8 min
        "retry_delay":              timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "max_retry_delay":          timedelta(minutes=30),
        "execution_timeout":        timedelta(seconds=300),
    },
) as dag:

    fetch_weather = PythonOperator(
        task_id="fetch_and_store_weather",
        python_callable=fetch_and_store_weather,
    )

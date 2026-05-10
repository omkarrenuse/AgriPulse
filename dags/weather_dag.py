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
            # ── Current weather (free tier) ───────────────────────────────────
            url = (
                f"https://api.openweathermap.org/data/2.5/weather"
                f"?lat={farm['lat']}&lon={farm['lon']}"
                f"&appid={api_key}&units=metric"
            )
            resp = requests.get(url, timeout=10)
            resp.raise_for_status()
            data = resp.json()

            weather_id  = data["weather"][0]["id"]
            condition   = map_condition(weather_id)
            description = data["weather"][0].get("description", "")
            rainfall_mm = data.get("rain", {}).get("1h", 0.0)
            wind_kmh    = data["wind"]["speed"] * 3.6          # m/s → km/h
            feels_like  = data["main"].get("feels_like", None)
            humidity    = data["main"].get("humidity", None)    # %
            pressure    = data["main"].get("pressure", None)    # hPa
            cloud_pct   = data.get("clouds", {}).get("all", None)
            vis_m       = data.get("visibility", None)
            vis_km      = round(vis_m / 1000, 2) if vis_m is not None else None

            # ── UV index — One Call API 3.0 (free up to 1000 calls/day) ──────
            # Falls back to 0 if the key doesn't have One Call access
            uv_index = 0.0
            try:
                uv_url = (
                    f"https://api.openweathermap.org/data/3.0/onecall"
                    f"?lat={farm['lat']}&lon={farm['lon']}"
                    f"&exclude=minutely,hourly,daily,alerts"
                    f"&appid={api_key}&units=metric"
                )
                uv_resp = requests.get(uv_url, timeout=10)
                if uv_resp.status_code == 200:
                    uv_index = uv_resp.json().get("current", {}).get("uvi", 0.0)
                elif uv_resp.status_code == 401:
                    # Key doesn't have One Call 3.0 — try legacy 2.5 UV endpoint
                    uv_url2 = (
                        f"https://api.openweathermap.org/data/2.5/uvi"
                        f"?lat={farm['lat']}&lon={farm['lon']}&appid={api_key}"
                    )
                    uv_resp2 = requests.get(uv_url2, timeout=10)
                    if uv_resp2.status_code == 200:
                        uv_index = uv_resp2.json().get("value", 0.0)
            except Exception as e:
                log.debug(f"[WEATHER] UV fetch skipped for {farm['farm_id']}: {e}")

            cursor.execute("""
                INSERT INTO weather_events
                    (time, farm_id, condition, description, rainfall_mm, wind_kmh,
                     uv_index, feels_like, humidity_pct, pressure_hpa,
                     cloud_pct, visibility_km)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                datetime.now(timezone.utc),
                farm["farm_id"],
                condition,
                description,
                round(rainfall_mm, 1),
                round(wind_kmh, 1),
                round(float(uv_index), 1),
                round(feels_like, 1) if feels_like is not None else None,
                round(humidity, 1)   if humidity   is not None else None,
                round(pressure, 1)   if pressure   is not None else None,
                round(cloud_pct, 1)  if cloud_pct  is not None else None,
                vis_km,
            ))
            rows_inserted += 1
            log.info(f"[WEATHER] {farm['farm_id']} {farm['name']}: "
                     f"{condition} ({description}) rain={rainfall_mm}mm "
                     f"wind={wind_kmh:.1f}km/h feels={feels_like}°C uv={uv_index}")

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

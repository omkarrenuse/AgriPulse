"""
AgriPulse — Yield Predictor Microservice
FastAPI + XGBoost

Reads last 30 days of sensor readings + weather events from TimescaleDB,
engineers features, and predicts crop yield (tonnes/hectare) for the next harvest.

POST /predict  { "farm_id": "FARM-001" }
GET  /health
"""

import os
import sys
import logging
from datetime import datetime, timezone
from typing import Optional

import numpy as np
import psycopg2
import psycopg2.extras
from fastapi import Depends, FastAPI, HTTPException
from pydantic import BaseModel, Field
import xgboost as xgb

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from shared.auth import require_api_key  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("yield_predictor")

app = FastAPI(
    title="AgriPulse Yield Predictor",
    version="1.0.0",
    description=(
        "Predicts crop yield (tonnes/ha) for the next harvest using XGBoost "
        "trained on 30-day sensor and weather history. "
        "Requires `X-ML-API-Key` header when `ML_API_KEY` env var is set."
    ),
    dependencies=[Depends(require_api_key)],
)

DB_URL = os.getenv(
    "DATABASE_URL",
    "postgres://agripulse:secret@localhost:5432/agripulse"
)

# ── Crop yield baselines (tonnes/ha) — India averages ─────────────────────────
CROP_BASELINES = {
    "wheat":     3.5,
    "rice":      2.8,
    "cotton":    1.8,   # lint
    "sugarcane": 70.0,
    "maize":     2.9,
    "default":   3.0,
}

# ── Optimal ranges for each sensor metric ─────────────────────────────────────
OPTIMAL = {
    "soil_moisture": (40.0, 70.0),
    "temperature":   (20.0, 32.0),
    "humidity":      (50.0, 80.0),
    "soil_ph":       (6.0,  7.5),
}


def get_db():
    """Return a psycopg2 connection."""
    return psycopg2.connect(DB_URL)


def fetch_farm(farm_id: str) -> Optional[dict]:
    """Fetch farm metadata."""
    with get_db() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                "SELECT id, name, crop, region FROM farms WHERE id = %s",
                (farm_id,)
            )
            row = cur.fetchone()
            return dict(row) if row else None


def fetch_sensor_features(farm_id: str) -> Optional[dict]:
    """
    Aggregate last 30 days of sensor readings into ML features.
    Returns None if insufficient data (<10 readings).
    """
    sql = """
        SELECT
            avg(soil_moisture)          AS avg_moisture,
            stddev(soil_moisture)       AS std_moisture,
            avg(temperature)            AS avg_temp,
            max(temperature)            AS max_temp,
            min(temperature)            AS min_temp,
            avg(humidity)               AS avg_humidity,
            avg(soil_ph)                AS avg_ph,
            avg(soil_temp)              AS avg_soil_temp,
            avg(light_lux)              AS avg_light,
            count(*)                    AS reading_count,
            sum(CASE WHEN anomaly THEN 1 ELSE 0 END) AS anomaly_count
        FROM sensor_readings
        WHERE farm_id = %s
          AND time >= now() - INTERVAL '30 days'
    """
    with get_db() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, (farm_id,))
            row = cur.fetchone()
            if not row or row["reading_count"] is None or int(row["reading_count"]) < 10:
                return None
            return {k: float(v) if v is not None else 0.0 for k, v in row.items()}


def fetch_weather_features(farm_id: str) -> dict:
    """Aggregate last 30 days of weather events."""
    sql = """
        SELECT
            avg(rainfall_mm)    AS avg_rainfall,
            sum(rainfall_mm)    AS total_rainfall,
            avg(wind_kmh)       AS avg_wind,
            avg(uv_index)       AS avg_uv,
            count(*)            AS weather_count
        FROM weather_events
        WHERE farm_id = %s
          AND time >= now() - INTERVAL '30 days'
    """
    with get_db() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, (farm_id,))
            row = cur.fetchone()
            if not row or row["weather_count"] is None or int(row["weather_count"]) == 0:
                # Return neutral defaults if no weather data
                return {
                    "avg_rainfall": 5.0,
                    "total_rainfall": 150.0,
                    "avg_wind": 12.0,
                    "avg_uv": 5.0,
                    "weather_count": 0.0,
                }
            return {k: float(v) if v is not None else 0.0 for k, v in row.items()}


def stress_score(features: dict) -> float:
    """
    Compute a 0–1 stress score based on how far sensor averages deviate
    from optimal ranges. 0 = perfect conditions, 1 = maximum stress.
    """
    penalties = []
    for metric, (lo, hi) in OPTIMAL.items():
        val = features.get(f"avg_{metric.replace('soil_', '')}", None)
        if val is None:
            val = features.get(f"avg_{metric}", None)
        if val is None:
            continue
        if val < lo:
            penalties.append(min(1.0, (lo - val) / lo))
        elif val > hi:
            penalties.append(min(1.0, (val - hi) / hi))
        else:
            penalties.append(0.0)
    return float(np.mean(penalties)) if penalties else 0.0


def build_feature_vector(sensor: dict, weather: dict, crop: str) -> np.ndarray:
    """
    Assemble the 15-feature vector the XGBoost model expects.
    Features are designed to be interpretable and physically meaningful.
    """
    anomaly_rate = sensor["anomaly_count"] / max(sensor["reading_count"], 1)
    temp_range = sensor["max_temp"] - sensor["min_temp"]
    moisture_cv = sensor["std_moisture"] / max(sensor["avg_moisture"], 1)  # coefficient of variation

    features = [
        sensor["avg_moisture"],          # f0: mean soil moisture %
        sensor["std_moisture"],          # f1: moisture variability
        sensor["avg_temp"],              # f2: mean temperature °C
        temp_range,                      # f3: diurnal temp range
        sensor["avg_humidity"],          # f4: mean humidity %
        sensor["avg_ph"],                # f5: mean soil pH
        sensor["avg_soil_temp"],         # f6: mean soil temperature
        sensor["avg_light"],             # f7: mean light intensity
        weather["avg_rainfall"],         # f8: mean daily rainfall mm
        weather["total_rainfall"],       # f9: total 30-day rainfall mm
        weather["avg_uv"],               # f10: mean UV index
        anomaly_rate,                    # f11: fraction of anomalous readings
        moisture_cv,                     # f12: moisture coefficient of variation
        stress_score({**sensor, **weather}),  # f13: composite stress score
        float(datetime.now(timezone.utc).month),  # f14: current month (seasonality)
    ]
    return np.array(features, dtype=np.float32).reshape(1, -1)


def build_model(crop: str) -> xgb.XGBRegressor:
    """
    Build and train an XGBoost model on synthetic but physically realistic
    training data. In production this would load a pre-trained model from
    a model registry (MLflow, S3, etc.).

    The synthetic data encodes domain knowledge:
    - Yield increases with optimal moisture, temperature, pH
    - Yield decreases with anomaly rate, stress score, extreme temps
    - Crop-specific baselines
    """
    rng = np.random.default_rng(42)
    n = 2000
    baseline = CROP_BASELINES.get(crop, CROP_BASELINES["default"])

    # Generate realistic feature distributions
    moisture    = rng.normal(55, 12, n).clip(10, 95)
    std_moist   = rng.exponential(5, n).clip(0.5, 20)
    temp        = rng.normal(27, 6, n).clip(5, 45)
    temp_range  = rng.normal(10, 3, n).clip(2, 25)
    humidity    = rng.normal(65, 12, n).clip(20, 95)
    ph          = rng.normal(6.8, 0.8, n).clip(4.5, 9.0)
    soil_temp   = temp - rng.uniform(1, 5, n)
    light       = rng.normal(30000, 15000, n).clip(0, 80000)
    rainfall    = rng.exponential(4, n).clip(0, 30)
    total_rain  = rainfall * 30 + rng.normal(0, 20, n)
    uv          = rng.normal(5, 2, n).clip(0, 12)
    anomaly_r   = rng.beta(1, 20, n)
    moist_cv    = std_moist / moisture
    month       = rng.integers(1, 13, n).astype(float)

    # Stress score proxy
    moist_stress = np.where(moisture < 40, (40 - moisture) / 40,
                   np.where(moisture > 70, (moisture - 70) / 30, 0))
    temp_stress  = np.where(temp < 20, (20 - temp) / 20,
                   np.where(temp > 32, (temp - 32) / 13, 0))
    ph_stress    = np.where(ph < 6.0, (6.0 - ph) / 1.5,
                   np.where(ph > 7.5, (ph - 7.5) / 1.5, 0))
    stress       = (moist_stress + temp_stress + ph_stress) / 3

    X = np.column_stack([
        moisture, std_moist, temp, temp_range, humidity, ph,
        soil_temp, light, rainfall, total_rain, uv,
        anomaly_r, moist_cv, stress, month
    ]).astype(np.float32)

    # Yield = baseline × (1 - stress) × rainfall_factor × anomaly_penalty + noise
    rain_factor   = np.clip(total_rain / 150, 0.5, 1.3)
    anomaly_pen   = 1 - anomaly_r * 0.4
    y = (baseline
         * (1 - stress * 0.6)
         * rain_factor
         * anomaly_pen
         + rng.normal(0, baseline * 0.05, n))
    y = y.clip(baseline * 0.1, baseline * 1.5)

    model = xgb.XGBRegressor(
        n_estimators=200,
        max_depth=5,
        learning_rate=0.05,
        subsample=0.8,
        colsample_bytree=0.8,
        random_state=42,
        verbosity=0,
    )
    model.fit(X, y)
    return model


# ── Cache models per crop so we don't retrain on every request ─────────────────
_model_cache: dict[str, xgb.XGBRegressor] = {}

def get_model(crop: str) -> xgb.XGBRegressor:
    if crop not in _model_cache:
        logger.info(f"Training model for crop: {crop}")
        _model_cache[crop] = build_model(crop)
    return _model_cache[crop]


# ── API ────────────────────────────────────────────────────────────────────────

class PredictRequest(BaseModel):
    farm_id: str = Field(..., example="FARM-001", description="Farm identifier (FARM-NNN format)")


class PredictResponse(BaseModel):
    farm_id:          str
    crop:             str
    region:           str
    predicted_yield:  float   # tonnes/ha
    baseline_yield:   float   # historical average for this crop
    yield_index:      float   # predicted / baseline (1.0 = average)
    confidence:       str     # "high" / "medium" / "low"
    stress_score:     float   # 0–1
    data_points:      int     # sensor readings used
    forecast_horizon: str     # "next harvest"
    generated_at:     str


@app.get("/health", summary="Health check", tags=["ops"])
def health():
    return {"status": "ok", "service": "yield_predictor"}


@app.post("/predict", response_model=PredictResponse, summary="Predict crop yield", tags=["ml"])
def predict(req: PredictRequest):
    farm = fetch_farm(req.farm_id)
    if not farm:
        raise HTTPException(status_code=404, detail=f"Farm {req.farm_id} not found")

    sensor = fetch_sensor_features(req.farm_id)
    if sensor is None:
        raise HTTPException(
            status_code=422,
            detail="Insufficient sensor data — need at least 10 readings in the last 30 days"
        )

    weather = fetch_weather_features(req.farm_id)
    crop = (farm.get("crop") or "default").lower()
    baseline = CROP_BASELINES.get(crop, CROP_BASELINES["default"])

    model = get_model(crop)
    X = build_feature_vector(sensor, weather, crop)
    predicted = float(model.predict(X)[0])
    predicted = max(baseline * 0.05, predicted)  # floor at 5% of baseline

    s_score = stress_score(sensor)
    data_pts = int(sensor["reading_count"])

    # Confidence based on data volume and stress score
    if data_pts >= 500 and s_score < 0.3:
        confidence = "high"
    elif data_pts >= 100:
        confidence = "medium"
    else:
        confidence = "low"

    return PredictResponse(
        farm_id=req.farm_id,
        crop=crop,
        region=farm.get("region", "unknown"),
        predicted_yield=round(predicted, 2),
        baseline_yield=baseline,
        yield_index=round(predicted / baseline, 3),
        confidence=confidence,
        stress_score=round(s_score, 3),
        data_points=data_pts,
        forecast_horizon="next harvest",
        generated_at=datetime.now(timezone.utc).isoformat(),
    )

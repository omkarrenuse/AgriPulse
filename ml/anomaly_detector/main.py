"""
AgriPulse — Anomaly Detector Microservice
FastAPI + Isolation Forest

Reads recent sensor readings for a farm, fits an Isolation Forest,
and returns which readings are anomalous and why.

POST /detect   { "farm_id": "FARM-001", "hours": 24 }
GET  /health
"""

import os
import logging
from datetime import datetime, timezone
from typing import Optional

import numpy as np
import psycopg2
import psycopg2.extras
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("anomaly_detector")

app = FastAPI(title="AgriPulse Anomaly Detector", version="1.0.0")

DB_URL = os.getenv(
    "DATABASE_URL",
    "postgres://agripulse:secret@localhost:5432/agripulse"
)

# ── Physical thresholds for rule-based explanation ────────────────────────────
THRESHOLDS = {
    "soil_moisture": {"low": 20.0,  "high": 90.0,  "unit": "%"},
    "temperature":   {"low": 2.0,   "high": 42.0,  "unit": "°C"},
    "humidity":      {"low": 15.0,  "high": 95.0,  "unit": "%"},
    "soil_ph":       {"low": 4.5,   "high": 8.5,   "unit": "pH"},
    "soil_temp":     {"low": 2.0,   "high": 40.0,  "unit": "°C"},
    "light_lux":     {"low": -1.0,  "high": 120000.0, "unit": "lux"},
}

FEATURE_COLS = ["soil_moisture", "temperature", "humidity", "soil_ph", "soil_temp", "light_lux"]


def get_db():
    return psycopg2.connect(DB_URL)


def fetch_readings(farm_id: str, hours: int) -> list[dict]:
    """Fetch recent sensor readings for a farm."""
    sql = """
        SELECT
            time,
            soil_moisture,
            temperature,
            humidity,
            soil_ph,
            soil_temp,
            light_lux,
            anomaly AS simulator_anomaly
        FROM sensor_readings
        WHERE farm_id = %s
          AND time >= now() - make_interval(hours => %s)
        ORDER BY time DESC
        LIMIT 500
    """
    with get_db() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, (farm_id, hours))
            rows = cur.fetchall()
    # Cast Decimal → float so numpy arithmetic works correctly
    result = []
    for r in rows:
        row = dict(r)
        for col in FEATURE_COLS:
            if row.get(col) is not None:
                row[col] = float(row[col])
        result.append(row)
    return result


def explain_anomaly(reading: dict, z_scores: dict) -> list[str]:
    """
    Generate human-readable explanations for why a reading is anomalous.
    Combines statistical (z-score) and rule-based (threshold) checks.
    """
    reasons = []

    # Rule-based threshold violations
    for metric, bounds in THRESHOLDS.items():
        val = reading.get(metric)
        if val is None:
            continue
        if val < bounds["low"]:
            reasons.append(
                f"{metric.replace('_', ' ')} critically low: "
                f"{val:.1f}{bounds['unit']} (threshold: {bounds['low']}{bounds['unit']})"
            )
        elif val > bounds["high"]:
            reasons.append(
                f"{metric.replace('_', ' ')} critically high: "
                f"{val:.1f}{bounds['unit']} (threshold: {bounds['high']}{bounds['unit']})"
            )

    # Statistical outliers (|z| > 2.5)
    for metric, z in z_scores.items():
        if abs(z) > 2.5:
            direction = "above" if z > 0 else "below"
            reasons.append(
                f"{metric.replace('_', ' ')} is {abs(z):.1f}σ {direction} farm average"
            )

    return reasons if reasons else ["Statistical outlier — no single threshold violated"]


def run_isolation_forest(readings: list[dict]) -> list[dict]:
    """
    Fit Isolation Forest on the readings and return anomaly scores.
    contamination=0.05 means we expect ~5% of readings to be anomalous.
    """
    # Build feature matrix
    X = []
    valid_indices = []
    for i, r in enumerate(readings):
        row = [r.get(col) or 0.0 for col in FEATURE_COLS]
        if any(v is None for v in row):
            continue
        X.append(row)
        valid_indices.append(i)

    if len(X) < 5:
        return []

    X_arr = np.array(X, dtype=np.float32)

    # Scale features
    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X_arr)

    # Fit Isolation Forest
    clf = IsolationForest(
        n_estimators=100,
        contamination=0.05,
        random_state=42,
        n_jobs=-1,
    )
    labels = clf.fit_predict(X_scaled)       # -1 = anomaly, 1 = normal
    scores = clf.score_samples(X_scaled)     # lower = more anomalous

    # Compute z-scores per feature for explanation
    means = X_arr.mean(axis=0)
    stds  = X_arr.std(axis=0) + 1e-8

    results = []
    for idx, (label, score) in zip(valid_indices, zip(labels, scores)):
        reading = readings[idx]
        is_anomaly = label == -1

        if is_anomaly:
            row = np.array([reading.get(col) or 0.0 for col in FEATURE_COLS])
            z_scores = {
                col: float((row[j] - means[j]) / stds[j])
                for j, col in enumerate(FEATURE_COLS)
            }
            reasons = explain_anomaly(reading, z_scores)
        else:
            reasons = []

        results.append({
            "time":             reading["time"].isoformat() if hasattr(reading["time"], "isoformat") else str(reading["time"]),
            "is_anomaly":       is_anomaly,
            "anomaly_score":    round(float(score), 4),  # lower = more anomalous
            "simulator_flag":   bool(reading.get("simulator_anomaly", False)),
            "soil_moisture":    reading.get("soil_moisture"),
            "temperature":      reading.get("temperature"),
            "humidity":         reading.get("humidity"),
            "soil_ph":          reading.get("soil_ph"),
            "reasons":          reasons,
        })

    return results


# ── API ────────────────────────────────────────────────────────────────────────

class DetectRequest(BaseModel):
    farm_id: str
    hours:   int = 24   # look-back window


class AnomalyReading(BaseModel):
    time:           str
    is_anomaly:     bool
    anomaly_score:  float
    simulator_flag: bool
    soil_moisture:  Optional[float]
    temperature:    Optional[float]
    humidity:       Optional[float]
    soil_ph:        Optional[float]
    reasons:        list[str]


class DetectResponse(BaseModel):
    farm_id:          str
    window_hours:     int
    total_readings:   int
    anomaly_count:    int
    anomaly_rate:     float
    severity:         str   # "normal" / "warning" / "critical"
    anomalies:        list[AnomalyReading]
    generated_at:     str


@app.get("/health")
def health():
    return {"status": "ok", "service": "anomaly_detector"}


@app.post("/detect", response_model=DetectResponse)
def detect(req: DetectRequest):
    if req.hours < 1 or req.hours > 168:
        raise HTTPException(status_code=400, detail="hours must be between 1 and 168")

    readings = fetch_readings(req.farm_id, req.hours)
    if not readings:
        raise HTTPException(
            status_code=422,
            detail=f"No sensor data found for {req.farm_id} in the last {req.hours} hours"
        )

    results = run_isolation_forest(readings)

    anomalies = [r for r in results if r["is_anomaly"]]
    anomaly_count = len(anomalies)
    total = len(results)
    anomaly_rate = round(anomaly_count / total, 3) if total > 0 else 0.0

    # Severity classification
    if anomaly_rate > 0.15:
        severity = "critical"
    elif anomaly_rate > 0.05:
        severity = "warning"
    else:
        severity = "normal"

    return DetectResponse(
        farm_id=req.farm_id,
        window_hours=req.hours,
        total_readings=total,
        anomaly_count=anomaly_count,
        anomaly_rate=anomaly_rate,
        severity=severity,
        anomalies=[AnomalyReading(**a) for a in anomalies],
        generated_at=datetime.now(timezone.utc).isoformat(),
    )

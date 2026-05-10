"""
AgriPulse — Price Forecaster Microservice
FastAPI + StatsForecast AutoARIMA

Reads market_prices history from TimescaleDB and returns a 7-day
commodity price forecast with trend and confidence intervals.

POST /forecast  { "commodity": "wheat", "market": "Delhi" }
GET  /commodities  — list available commodities
GET  /health
"""

import os
import sys
import logging
from datetime import datetime, timezone, timedelta
from typing import Optional

import numpy as np
import pandas as pd
import psycopg2
import psycopg2.extras
from fastapi import Depends, FastAPI, HTTPException
from pydantic import BaseModel, Field
from statsforecast import StatsForecast
from statsforecast.models import AutoARIMA

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from shared.auth import require_api_key  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("price_forecaster")

app = FastAPI(
    title="AgriPulse Price Forecaster",
    version="1.0.0",
    description=(
        "Forecasts commodity prices for the next 7 days using AutoARIMA. "
        "Requires `X-ML-API-Key` header when `ML_API_KEY` env var is set."
    ),
    dependencies=[Depends(require_api_key)],
)

DB_URL = os.getenv(
    "DATABASE_URL",
    "postgres://agripulse:secret@localhost:5432/agripulse"
)

# ── Commodity reference prices (₹/quintal) — India MSP / mandi averages ───────
COMMODITY_REFERENCE = {
    "wheat":     2275.0,
    "rice":      2183.0,
    "cotton":    6620.0,
    "sugarcane": 315.0,
    "maize":     2090.0,
    "soybean":   4600.0,
    "onion":     1800.0,
    "tomato":    2500.0,
}


def get_db():
    return psycopg2.connect(DB_URL)


def fetch_price_history(commodity: str, market: Optional[str] = None) -> pd.DataFrame:
    """
    Fetch price history for a commodity from TimescaleDB.
    Returns a DataFrame with columns [ds, y].
    """
    try:
        if market:
            sql = """
                SELECT time AS ds, price_inr AS y
                FROM market_prices
                WHERE lower(commodity) = lower(%s)
                  AND lower(market) = lower(%s)
                ORDER BY time ASC
            """
            params = (commodity, market)
        else:
            sql = """
                SELECT
                    time_bucket('1 day', time) AS ds,
                    avg(price_inr) AS y
                FROM market_prices
                WHERE lower(commodity) = lower(%s)
                GROUP BY ds
                ORDER BY ds ASC
            """
            params = (commodity,)

        with get_db() as conn:
            df = pd.read_sql(sql, conn, params=params)

        if df.empty:
            return df

        df["ds"] = pd.to_datetime(df["ds"]).dt.tz_localize(None)
        df["y"] = df["y"].astype(float)
        return df
    except Exception as e:
        logger.warning(f"DB fetch failed: {e}")
        return pd.DataFrame()


def generate_synthetic_history(commodity: str) -> pd.DataFrame:
    """
    Generate realistic synthetic price history when DB has insufficient data.
    Uses seasonal patterns typical for Indian agricultural commodities.
    """
    rng = np.random.default_rng(hash(commodity) % (2**32))
    base = COMMODITY_REFERENCE.get(commodity.lower(), 2500.0)

    dates = pd.date_range(
        end=datetime.now() - timedelta(days=1),
        periods=180,
        freq="D"
    )
    n = len(dates)

    day_of_year = np.array([d.timetuple().tm_yday for d in dates])
    seasonal = 0.12 * base * np.sin(2 * np.pi * (day_of_year - 60) / 365)
    weekly   = 0.02 * base * np.sin(2 * np.pi * np.arange(n) / 7)
    trend    = base * 0.05 * np.arange(n) / 365
    noise    = np.cumsum(rng.normal(0, base * 0.015, n)) * 0.3

    prices = (base + seasonal + weekly + trend + noise).clip(base * 0.6, base * 1.6)
    return pd.DataFrame({"ds": dates, "y": prices})


def run_autoarima(df: pd.DataFrame, periods: int = 7) -> list[dict]:
    """
    Fit AutoARIMA via StatsForecast and return forecast rows.
    StatsForecast expects a DataFrame with columns: unique_id, ds, y
    """
    sf_df = df.copy()
    sf_df["unique_id"] = "price"
    sf_df = sf_df.rename(columns={"ds": "ds", "y": "y"})[["unique_id", "ds", "y"]]
    sf_df["ds"] = pd.to_datetime(sf_df["ds"])

    sf = StatsForecast(
        models=[AutoARIMA(season_length=7)],
        freq="D",
        n_jobs=1,
    )
    sf.fit(sf_df)
    forecast_df = sf.predict(h=periods, level=[80])

    # forecast_df columns: unique_id, ds, AutoARIMA, AutoARIMA-lo-80, AutoARIMA-hi-80
    results = []
    for _, row in forecast_df.iterrows():
        results.append({
            "ds":         row["ds"].strftime("%Y-%m-%d"),
            "yhat":       round(float(row["AutoARIMA"]), 2),
            "yhat_lower": round(float(row.get("AutoARIMA-lo-80", row["AutoARIMA"] * 0.95)), 2),
            "yhat_upper": round(float(row.get("AutoARIMA-hi-80", row["AutoARIMA"] * 1.05)), 2),
        })
    return results


# ── API ────────────────────────────────────────────────────────────────────────

class ForecastRequest(BaseModel):
    commodity: str          = Field(..., example="wheat", description="Commodity name (wheat, rice, cotton, sugarcane, maize, soybean, onion, tomato)")
    market:    Optional[str] = Field(None, example="Ludhiana", description="Optional market/mandi name to filter history")
    days:      int           = Field(7, ge=1, le=30, description="Forecast horizon in days (1–30)")


class ForecastDay(BaseModel):
    date:        str
    price_inr:   float
    lower_bound: float
    upper_bound: float


class ForecastResponse(BaseModel):
    commodity:    str
    market:       Optional[str]
    unit:         str
    forecast:     list[ForecastDay]
    trend:        str    # "rising" / "falling" / "stable"
    trend_pct:    float
    data_source:  str    # "historical" or "synthetic"
    history_days: int
    generated_at: str


@app.get("/health", summary="Health check", tags=["ops"])
def health():
    return {"status": "ok", "service": "price_forecaster"}


@app.get("/commodities", summary="List available commodities", tags=["ml"])
def list_commodities():
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT DISTINCT lower(commodity) FROM market_prices ORDER BY 1")
                rows = [r[0] for r in cur.fetchall()]
        if not rows:
            rows = list(COMMODITY_REFERENCE.keys())
        return {"commodities": rows}
    except Exception as e:
        return {"commodities": list(COMMODITY_REFERENCE.keys()), "note": str(e)}


@app.post("/forecast", response_model=ForecastResponse, summary="Forecast commodity prices", tags=["ml"])
def forecast(req: ForecastRequest):
    if req.days < 1 or req.days > 30:
        raise HTTPException(status_code=400, detail="days must be between 1 and 30")

    commodity = req.commodity.lower()
    df = fetch_price_history(commodity, req.market)
    data_source = "historical"

    if len(df) < 30:
        logger.info(f"Insufficient history for {commodity}, using synthetic data")
        df = generate_synthetic_history(commodity)
        data_source = "synthetic"

    history_days = len(df)

    try:
        raw_forecast = run_autoarima(df, periods=req.days)
    except Exception as e:
        logger.error(f"AutoARIMA failed: {e}")
        raise HTTPException(status_code=500, detail=f"Forecast model error: {str(e)}")

    forecast_days = [
        ForecastDay(
            date=row["ds"],
            price_inr=row["yhat"],
            lower_bound=row["yhat_lower"],
            upper_bound=row["yhat_upper"],
        )
        for row in raw_forecast
    ]

    if len(forecast_days) >= 2:
        first_price = forecast_days[0].price_inr
        last_price  = forecast_days[-1].price_inr
        trend_pct   = round((last_price - first_price) / max(first_price, 1) * 100, 2)
        trend = "rising" if trend_pct > 2 else ("falling" if trend_pct < -2 else "stable")
    else:
        trend_pct = 0.0
        trend = "stable"

    return ForecastResponse(
        commodity=commodity,
        market=req.market,
        unit="₹/quintal",
        forecast=forecast_days,
        trend=trend,
        trend_pct=trend_pct,
        data_source=data_source,
        history_days=history_days,
        generated_at=datetime.now(timezone.utc).isoformat(),
    )

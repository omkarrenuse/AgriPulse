"""
AgriPulse — Sensor Simulator
Simulates realistic soil/weather sensor readings for multiple farms
and publishes them to Kafka topics.

Run:  pip install confluent-kafka faker
      python simulator.py
"""

import json
import math
import random
import time
import signal
import sys
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from typing import List

from confluent_kafka import Producer

# ── Config ────────────────────────────────────────────────────────────────────

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_SENSOR    = "sensor-readings"
TOPIC_WEATHER   = "weather-events"
INTERVAL_SEC    = 5       # how often each farm publishes
NUM_FARMS       = 10      # virtual farms to simulate

# ── Data models ───────────────────────────────────────────────────────────────

@dataclass
class SensorReading:
    farm_id:       str
    timestamp:     str
    soil_moisture: float   # % volumetric water content (0–100)
    temperature:   float   # °C
    humidity:      float   # % relative humidity
    soil_ph:       float   # pH 0–14
    soil_temp:     float   # °C
    light_lux:     float   # lux
    anomaly:       bool    # injected fault flag


@dataclass
class WeatherEvent:
    farm_id:      str
    timestamp:    str
    condition:    str      # clear | cloudy | rain | storm | frost
    rainfall_mm:  float
    wind_kmh:     float
    uv_index:     float


# ── Realism helpers ───────────────────────────────────────────────────────────

def day_of_year() -> int:
    return datetime.now().timetuple().tm_yday


def hour_of_day() -> float:
    now = datetime.now()
    return now.hour + now.minute / 60.0


def seasonal_temp_base() -> float:
    """India context: hot summers (Apr–Jun), mild winters (Dec–Feb)."""
    doy = day_of_year()
    # Peak ~42°C around day 150 (end May), trough ~18°C around day 355 (Dec)
    return 30 + 12 * math.sin((doy - 80) * 2 * math.pi / 365)


def diurnal_offset(amplitude: float = 7.0) -> float:
    """Temperature rises midday, drops at dawn."""
    hour = hour_of_day()
    return amplitude * math.sin((hour - 6) * math.pi / 12)


def gauss(mean: float, std: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, random.gauss(mean, std)))


# ── Per-farm baseline profiles ─────────────────────────────────────────────────

def make_farm_profiles(n: int) -> List[dict]:
    """Each farm gets slightly different baseline conditions."""
    crops   = ["wheat", "rice", "cotton", "sugarcane", "maize"]
    regions = ["Punjab", "Maharashtra", "Andhra Pradesh", "Rajasthan", "UP"]

    # Fixed farm names matching the DB seed data
    names = [
        "Sharma Farm", "Patel Fields", "Reddy Acres", "Singh Estate",
        "Kumar Plots",  "Joshi Farm",   "Mehta Fields", "Rao Acres",
        "Verma Estate", "Gupta Plots",
    ]

    profiles = []
    for i in range(n):
        profiles.append({
            "farm_id":       f"FARM-{i+1:03d}",
            "name":          names[i] if i < len(names) else f"Farm {i+1}",
            "crop":          crops[i % len(crops)],
            "region":        regions[i % len(regions)],
            "base_moisture": random.uniform(40, 65),  # % VWC baseline
            "base_ph":       random.uniform(6.2, 7.4),
            "temp_offset":   random.uniform(-3, 3),   # small micro-climate shift
        })
    return profiles


# ── Reading generators ─────────────────────────────────────────────────────────

def generate_sensor_reading(profile: dict, inject_anomaly: bool = False) -> SensorReading:
    hour = hour_of_day()
    doy  = day_of_year()

    # Soil moisture: dips midday (evaporation), peaks at dawn
    moisture_diurnal = -10 * math.sin((hour - 6) * math.pi / 12)
    # Seasonal: drier in summer
    moisture_seasonal = -8 * math.sin((doy - 80) * 2 * math.pi / 365)
    moisture = gauss(
        profile["base_moisture"] + moisture_diurnal + moisture_seasonal,
        std=2.0, lo=5, hi=95
    )

    air_temp = gauss(
        seasonal_temp_base() + diurnal_offset() + profile["temp_offset"],
        std=0.8, lo=-5, hi=50
    )

    humidity = gauss(
        65 - 0.4 * air_temp + 15 * math.cos((hour - 14) * math.pi / 12),
        std=3.0, lo=10, hi=99
    )

    soil_ph   = gauss(profile["base_ph"],  std=0.05, lo=4.0, hi=9.0)
    soil_temp = gauss(air_temp - 2,        std=0.5,  lo=-5,  hi=45)

    # Light: zero at night, peak at noon
    light_raw = max(0, 80000 * math.sin((hour - 6) * math.pi / 12))
    light_lux = gauss(light_raw, std=light_raw * 0.1 + 100, lo=0, hi=120000)

    # Anomaly injection: sudden drought or sensor spike
    if inject_anomaly:
        anomaly_type = random.choice(["drought", "flood", "sensor_fault"])
        if anomaly_type == "drought":
            moisture = gauss(8, 2, 2, 15)      # critically dry
        elif anomaly_type == "flood":
            moisture = gauss(92, 1, 88, 99)    # waterlogged
        else:
            soil_ph = gauss(3.0, 0.2, 2.5, 3.5)   # sensor fault

    return SensorReading(
        farm_id=profile["farm_id"],
        timestamp=datetime.now(timezone.utc).isoformat(),
        soil_moisture=round(moisture, 2),
        temperature=round(air_temp, 2),
        humidity=round(humidity, 2),
        soil_ph=round(soil_ph, 2),
        soil_temp=round(soil_temp, 2),
        light_lux=round(light_lux, 1),
        anomaly=inject_anomaly,
    )


def generate_weather_event(profile: dict) -> WeatherEvent:
    doy  = day_of_year()
    # Monsoon (days 150–270): rain likely
    in_monsoon = 150 < doy < 270
    conditions = (
        ["rain", "rain", "storm", "cloudy", "clear"]
        if in_monsoon else
        ["clear", "clear", "cloudy", "clear", "rain"]
    )
    condition  = random.choice(conditions)
    rainfall   = gauss(12, 4, 0, 80) if condition in ("rain", "storm") else 0.0
    wind       = gauss(20, 8, 0, 100) if condition == "storm" else gauss(8, 4, 0, 40)
    uv         = gauss(3, 1, 0, 11) if condition in ("cloudy", "rain", "storm") else gauss(8, 1.5, 0, 11)

    return WeatherEvent(
        farm_id=profile["farm_id"],
        timestamp=datetime.now(timezone.utc).isoformat(),
        condition=condition,
        rainfall_mm=round(rainfall, 1),
        wind_kmh=round(wind, 1),
        uv_index=round(max(0, uv), 1),
    )


# ── Kafka helpers ──────────────────────────────────────────────────────────────

def make_producer() -> Producer:
    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id":         "agripulse-simulator",
        # Reliability settings (production-grade)
        "acks":              "all",
        "retries":           5,
        "retry.backoff.ms":  200,
    })


def delivery_report(err, msg):
    if err:
        print(f"[WARN] delivery failed: {err}", file=sys.stderr)


def publish(producer: Producer, topic: str, key: str, payload: dict):
    producer.produce(
        topic,
        key=key.encode(),
        value=json.dumps(payload).encode(),
        callback=delivery_report,
    )


# ── Main loop ─────────────────────────────────────────────────────────────────

def run():
    farms    = make_farm_profiles(NUM_FARMS)
    producer = make_producer()
    running  = True

    def shutdown(sig, frame):
        nonlocal running
        print("\n[INFO] shutting down simulator...")
        running = False

    signal.signal(signal.SIGINT,  shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    print(f"[INFO] AgriPulse simulator started — {NUM_FARMS} farms, {INTERVAL_SEC}s interval")
    print(f"[INFO] Publishing to Kafka at {KAFKA_BOOTSTRAP}")
    print(f"[INFO] Topics: {TOPIC_SENSOR}, {TOPIC_WEATHER}\n")

    tick = 0
    while running:
        tick += 1
        for profile in farms:
            # 0.5% chance of injecting an anomaly — tests the Go alert engine
            inject = random.random() < 0.005

            sensor  = generate_sensor_reading(profile, inject_anomaly=inject)
            weather = generate_weather_event(profile)

            publish(producer, TOPIC_SENSOR,  sensor.farm_id,  asdict(sensor))
            publish(producer, TOPIC_WEATHER, weather.farm_id, asdict(weather))

            if inject:
                print(f"[ANOMALY] {sensor.farm_id} — moisture={sensor.soil_moisture}% ph={sensor.soil_ph}")

        producer.poll(0)   # trigger delivery callbacks non-blocking

        # Flush every 10 ticks to ensure messages are sent
        if tick % 10 == 0:
            producer.flush(timeout=5)
            print(f"[INFO] tick={tick}  farms={NUM_FARMS}  published={tick * NUM_FARMS * 2} msgs")

        time.sleep(INTERVAL_SEC)

    producer.flush(timeout=10)
    print("[INFO] simulator stopped cleanly.")


if __name__ == "__main__":
    run()

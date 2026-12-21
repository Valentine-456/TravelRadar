from typing import Any

from fastapi import APIRouter

from backend.api import snapshots
from backend.api.snapshots import RedisDep, Timestamps

router = APIRouter(prefix="/weather")

KIND = "weather"


def to_feature(obs: dict[str, Any]) -> dict[str, Any]:
    return snapshots.point(obs["longitude"], obs["latitude"], {
        "locationId": obs["location_id"],
        "country": obs.get("country"),
        "temperatureC": obs.get("temperature_c"),
        "precipitationMm": obs.get("precipitation_mm"),
        "snowfallCm": obs.get("snowfall_cm"),
        "windSpeedKmh": obs.get("wind_speed_kmh"),
        "weatherCode": obs.get("weather_code"),
        "windGustKmh": obs.get("wind_gust_kmh"),
        "cloudCoverPct": obs.get("cloud_cover_pct"),
        "seenAt": obs.get("event_time"),
    })


@router.get("/timestamps", response_model=Timestamps)
def get_timestamps(r: RedisDep) -> Timestamps:
    return snapshots.timestamps(r, KIND)


@router.get("/latest")
def get_latest(r: RedisDep) -> dict[str, Any]:
    return snapshots.latest(r, KIND, to_feature)


@router.get("/{timestamp}")
def get_at(timestamp: int, r: RedisDep) -> dict[str, Any]:
    """Nordic city weather at `timestamp`, or the closest earlier 15-minute snapshot."""
    return snapshots.at(r, KIND, timestamp, to_feature)

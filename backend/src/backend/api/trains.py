from typing import Any

from fastapi import APIRouter

from backend.api import snapshots
from backend.api.snapshots import RedisDep, Timestamps

router = APIRouter(prefix="/trains")

KIND = "trains"


def to_feature(train: dict[str, Any]) -> dict[str, Any]:
    return snapshots.point(train["longitude"], train["latitude"], {
        "trainId": train["train_id"],
        "trainNumber": train["train_number"],
        "speed": round(train.get("speed_kmh") or 0),
        "accuracy": train.get("accuracy_m"),
        "seenAt": train.get("event_time"),
    })


@router.get("/timestamps", response_model=Timestamps)
def get_timestamps(r: RedisDep) -> Timestamps:
    return snapshots.timestamps(r, KIND)


@router.get("/latest")
def get_latest(r: RedisDep) -> dict[str, Any]:
    return snapshots.latest(r, KIND, to_feature)


@router.get("/{timestamp}")
def get_at(timestamp: int, r: RedisDep) -> dict[str, Any]:
    """Finnish trains at `timestamp`, or the closest earlier 1-minute snapshot."""
    return snapshots.at(r, KIND, timestamp, to_feature)

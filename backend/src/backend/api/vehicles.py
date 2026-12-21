from typing import Any

from fastapi import APIRouter

from backend.api import snapshots
from backend.api.snapshots import RedisDep, Timestamps

router = APIRouter(prefix="/vehicles")

KIND = "vehicles"


def to_feature(vehicle: dict[str, Any]) -> dict[str, Any]:
    delay_s = vehicle.get("delay_s")
    delay_valid = bool(vehicle.get("delay_valid"))
    delay_min = round(delay_s / 60, 1) if delay_valid and delay_s is not None else None
    return snapshots.point(vehicle["longitude"], vehicle["latitude"], {
        "vehicleId": vehicle["vehicle_id"],
        "mode": vehicle.get("mode") or "UNKNOWN",
        "operator": vehicle.get("operator"),
        "line": vehicle.get("line_public_code") or vehicle.get("line_name") or vehicle["vehicle_id"],
        "lineName": vehicle.get("line_name"),
        "speed": round(vehicle.get("speed_kmh") or 0) if vehicle.get("speed_kmh") is not None else None,
        "bearing": vehicle.get("bearing"),
        "delayS": delay_s if delay_valid else None,
        "delayMin": delay_min,
        "delayValid": delay_valid,
        "status": vehicle.get("vehicle_status"),
        "occupancy": vehicle.get("occupancy"),
        "inCongestion": vehicle.get("in_congestion"),
        "seenAt": vehicle.get("event_time"),
    })


@router.get("/timestamps", response_model=Timestamps)
def get_timestamps(r: RedisDep) -> Timestamps:
    return snapshots.timestamps(r, KIND)


@router.get("/latest")
def get_latest(r: RedisDep) -> dict[str, Any]:
    return snapshots.latest(r, KIND, to_feature)


@router.get("/{timestamp}")
def get_at(timestamp: int, r: RedisDep) -> dict[str, Any]:
    """Norwegian Entur vehicles at `timestamp`, or the closest earlier 5-minute snapshot."""
    return snapshots.at(r, KIND, timestamp, to_feature)

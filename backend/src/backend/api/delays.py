import json
from datetime import datetime
from typing import Any

from fastapi import APIRouter

from backend.api import snapshots
from backend.api.snapshots import RedisDep, Timestamps

router = APIRouter(prefix="/delays")

KIND = "delays"


MAX_AGE = 3600       # seconds; older predictions are not used for a forecast


def _properties(train: dict[str, Any]) -> dict[str, Any]:
    stops = train["predictions"]
    return {
        "trainId": train["train_id"],
        "trainNumber": train["train_number"],
        "category": train["train_category"],
        "trainType": train.get("train_type"),
        "commuterLine": train.get("commuter_line"),
        "lastStation": train["last_station"],
        "lastDelay": train["last_delay_min"],
        "maxLateProbability": max(s["late_probability"] for s in stops),
        "predictions": [{
            "stopsAhead": s["horizon_k"],
            "station": s["target_station"],
            "scheduledTime": s["target_scheduled_time"],
            "delay": s["predicted_delay_min"],
            "lateProbability": s["late_probability"],
            "alert": s["late_alert"],
        } for s in stops],
    }


def to_feature(train: dict[str, Any]) -> dict[str, Any]:
    """Placed at the train's next stop."""
    stop = train["predictions"][0]
    return snapshots.point(stop["target_longitude"], stop["target_latitude"], _properties(train))


def _arrival(stop: dict[str, Any]) -> float:
    """Predicted arrival (Unix seconds) = timetable + predicted delay."""
    scheduled = datetime.fromisoformat(stop["target_scheduled_time"].replace("Z", "+00:00"))
    return scheduled.timestamp() + stop["predicted_delay_min"] * 60


def forecast_feature(train: dict[str, Any], gps: dict[str, Any] | None, now: float, at: float) -> dict[str, Any] | None:
    """The train at the future time `at`, or None if it is outside its predicted stops.

    The model predicts arrival times, not positions. The position is estimated on a straight line between
    the predicted stops (from the current GPS position to the next one)."""
    stops = [(_arrival(s), s) for s in train["predictions"]]
    path = [(now, gps["longitude"], gps["latitude"])] if gps else []
    path += [(t, s["target_longitude"], s["target_latitude"]) for t, s in stops if t > now]
    for (t0, x0, y0), (t1, x1, y1) in zip(path, path[1:]):
        if t0 <= at <= t1 and t0 < t1:
            share = (at - t0) / (t1 - t0)
            following = next(s for t, s in stops if t >= t1)
            return snapshots.point(x0 + (x1 - x0) * share, y0 + (y1 - y0) * share, {
                **_properties(train), "forecast": True,
                "nextStation": following["target_station"], "nextDelay": following["predicted_delay_min"]})
    return None


@router.get("/timestamps", response_model=Timestamps)
def get_timestamps(r: RedisDep) -> Timestamps:
    return snapshots.timestamps(r, KIND)


@router.get("/latest")
def get_latest(r: RedisDep) -> dict[str, Any]:
    """Predicted delays of every running Finnish train (written by spark/jobs/score_delay_job.py)."""
    return snapshots.latest(r, KIND, to_feature)


@router.get("/forecast/{timestamp}")
def get_forecast(timestamp: int, r: RedisDep) -> dict[str, Any]:
    """Estimated positions of the running Finnish trains at a future time, from the newest predictions."""
    result = {"type": "FeatureCollection", "time": timestamp, "madeAt": None, "features": []}
    newest = {k: r.zrange(f"{k}:snaps", -1, -1) for k in (KIND, "trains")}
    if not newest[KIND] or not newest["trains"]:
        return result
    made_at, now = int(newest[KIND][0]), int(newest["trains"][0])
    if now - made_at > MAX_AGE:
        return result
    gps = {k: json.loads(v) for k, v in r.hgetall(f"trains:snap:{now}").items()}
    trains = [json.loads(v) for v in r.hvals(f"{KIND}:snap:{made_at}")]
    found = [forecast_feature(t, gps.get(t["train_id"]), now, max(timestamp, now)) for t in trains]
    return {**result, "madeAt": made_at, "features": [f for f in found if f]}


@router.get("/{timestamp}")
def get_at(timestamp: int, r: RedisDep) -> dict[str, Any]:
    return snapshots.at(r, KIND, timestamp, to_feature)

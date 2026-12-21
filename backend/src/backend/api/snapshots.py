"""Shared reading of Redis snapshots written by the Spark jobs.

Layout per kind (e.g. "planes", "ships"):
  <kind>:snaps         sorted set of snapshot timestamps (Unix seconds)
  <kind>:snap:<ts>     hash, one JSON value per object
"""

import json
from collections.abc import Callable
from functools import lru_cache
from typing import Annotated, Any

import redis
from fastapi import Depends
from pydantic import BaseModel

from backend.settings import get_settings

ToFeature = Callable[[dict[str, Any]], dict[str, Any]]


@lru_cache
def get_redis() -> redis.Redis:
    settings = get_settings()
    return redis.Redis(host=settings.redis_host, port=settings.redis_port, decode_responses=True)


RedisDep = Annotated[redis.Redis, Depends(get_redis)]


class Timestamps(BaseModel):
    timestamps: list[int]


def point(lon: float, lat: float, properties: dict[str, Any]) -> dict[str, Any]:
    return {"type": "Feature", "geometry": {"type": "Point", "coordinates": [lon, lat]}, "properties": properties}


def timestamps(r: redis.Redis, kind: str) -> Timestamps:
    return Timestamps(timestamps=[int(t) for t in r.zrange(f"{kind}:snaps", 0, -1)])


def latest(r: redis.Redis, kind: str, to_feature: ToFeature, overlap: int = 0) -> dict[str, Any]:
    return at(r, kind, "+inf", to_feature, overlap)


def at(r: redis.Redis, kind: str, timestamp: int | str, to_feature: ToFeature, overlap: int = 0) -> dict[str, Any]:
    """The snapshot at `timestamp`, or the closest earlier one.

    A snapshot that has just started holds only the objects seen so far. With `overlap` seconds, objects
    missing from it are filled in from the snapshot before, if that one is at most `overlap` older."""
    found = [int(t) for t in r.zrevrangebyscore(f"{kind}:snaps", timestamp, "-inf", start=0, num=2)]
    if not found:
        return {"type": "FeatureCollection", "time": None, "features": []}
    objects = r.hgetall(f"{kind}:snap:{found[0]}")
    if len(found) == 2 and found[0] - found[1] <= overlap:
        objects = r.hgetall(f"{kind}:snap:{found[1]}") | objects
    return {"type": "FeatureCollection", "time": found[0],
            "features": [to_feature(json.loads(raw)) for raw in objects.values()]}

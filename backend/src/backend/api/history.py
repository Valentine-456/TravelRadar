"""Run history of a Finnish train, read from the Cassandra serving layer (spark/jobs/serving_job.py)."""
from functools import lru_cache
from typing import Annotated, Any, Protocol

from fastapi import APIRouter, Depends, HTTPException, Query

from backend.settings import get_settings

router = APIRouter(prefix="/trains")

COLUMNS = ("departure_date, train_category, first_station, last_station, arrivals, late_arrivals, "
           "mean_delay_min, max_delay_min, final_delay_min")


class RunStore(Protocol):
    def train_runs(self, train_number: int, limit: int) -> list[dict[str, Any]]: ...


class CassandraRuns:
    def __init__(self, host: str, port: int, keyspace: str) -> None:
        from cassandra.cluster import Cluster
        self.session = Cluster([host], port=port, connect_timeout=5).connect(keyspace)
        self.query = self.session.prepare(
            f"SELECT {COLUMNS} FROM train_runs WHERE train_number = ? LIMIT ?")

    def train_runs(self, train_number: int, limit: int) -> list[dict[str, Any]]:
        rows = self.session.execute(self.query, (train_number, limit))
        return [{**r._asdict(), "departure_date": r.departure_date.date().isoformat()} for r in rows]


@lru_cache
def _cassandra() -> CassandraRuns:
    s = get_settings()
    return CassandraRuns(s.cassandra_host, s.cassandra_port, s.cassandra_keyspace)


def get_runs() -> RunStore:
    try:
        return _cassandra()
    except Exception as exc:          # not cached: the next request tries to connect again
        raise HTTPException(503, "Cassandra is not reachable") from exc


RunsDep = Annotated[RunStore, Depends(get_runs)]


@router.get("/{train_number}/history")
def get_history(train_number: int, store: RunsDep, limit: Annotated[int, Query(ge=1, le=60)] = 10) -> dict[str, Any]:
    """The latest runs of a train number, newest first: one row per operating day."""
    return {"trainNumber": train_number, "runs": [{
        "date": r["departure_date"],
        "category": r["train_category"],
        "firstStation": r["first_station"],
        "lastStation": r["last_station"],
        "arrivals": r["arrivals"],
        "lateArrivals": r["late_arrivals"],
        "meanDelay": r["mean_delay_min"],
        "maxDelay": r["max_delay_min"],
        "finalDelay": r["final_delay_min"],
    } for r in store.train_runs(train_number, limit)]}

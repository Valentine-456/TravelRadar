from __future__ import annotations

from fastapi.testclient import TestClient

from backend.api import history
from backend.main import app
from conftest import put_snapshot

PLANE = {"icao24": "4caf28", "callsign": "RYR2KK", "origin_country": "Ireland", "longitude": 6.289,
         "latitude": 55.6628, "altitude": 11010.9, "velocity": 255.92, "true_track": 99.25,
         "vertical_rate": -3.25, "on_ground": False, "squawk": "1000", "event_time": "2026-11-25T12:00:00.000Z"}
SHIP = {"mmsi": 265520430, "ship_name": "VAXO", "latitude": 59.33, "longitude": 18.08,
        "speed_knots": 0.1, "heading": 216.0, "nav_status": 5, "course": 214.5, "event_time": "2026-11-25T12:00:00.000Z"}
TRAIN = {"train_id": "2026-11-25_27", "train_number": 27, "longitude": 24.94, "latitude": 60.17,
         "speed_kmh": 142.4, "accuracy_m": 5.0, "event_time": "2026-11-25T12:00:00.000Z"}
VEHICLE = {"vehicle_id": "RUT:Vehicle:1001", "mode": "BUS", "operator": "RUT",
           "line_public_code": "31", "line_name": "Snaroya", "latitude": 59.91, "longitude": 10.75,
           "speed_kmh": 36.2, "bearing": 90.0, "delay_s": 240.0, "delay_valid": True,
           "vehicle_status": "IN_PROGRESS"}
WEATHER = {"location_id": "helsinki", "country": "FI", "latitude": 60.17, "longitude": 24.94,
           "temperature_c": -2.5, "precipitation_mm": 0.4, "snowfall_cm": 0.5,
           "wind_speed_kmh": 18.0, "weather_code": 71}


def test_config_endpoint(client, actual):
    """FT-API-01: Frontend configuration endpoint
    Objective: The frontend receives the Mapbox token and style from the backend, never from its own bundle.
    Steps: GET /api/config.
    Expected: HTTP 200 with camelCase keys mapboxToken and mapboxStyle."""
    r = client.get("/api/config")
    assert r.status_code == 200
    assert set(r.json()) == {"mapboxToken", "mapboxStyle"}
    actual(f"200, keys {sorted(r.json())}")


def test_timestamps_sorted(client, redis_db, actual):
    """FT-API-02: Snapshot timestamps for the time slider
    Objective: The slider lists every available snapshot, oldest first.
    Steps: Store plane snapshots at t+120, t, t+60 (in that order); GET /api/flights/timestamps.
    Expected: [t, t+60, t+120]."""
    t = 1795281420
    for ts in (t + 120, t, t + 60):
        put_snapshot(redis_db, "planes", ts, {"4caf28": PLANE})
    r = client.get("/api/flights/timestamps")
    assert r.json() == {"timestamps": [t, t + 60, t + 120]}
    actual(r.json())


def test_latest_flights_geojson(client, redis_db, actual):
    """FT-API-03: Latest flights as GeoJSON
    Objective: The map layer gets a valid GeoJSON FeatureCollection built from the newest snapshot.
    Steps: Store an older snapshot (1 plane) and a newer one (2 planes); GET /api/flights/latest.
    Expected: FeatureCollection with time = newest snapshot, 2 Point features with [lon, lat] coordinates and properties callsign, country, track, altitude (rounded), velocity (rounded)."""
    t = 1795281420
    put_snapshot(redis_db, "planes", t, {"4caf28": PLANE})
    put_snapshot(redis_db, "planes", t + 60, {"4caf28": PLANE, "abcdef": {**PLANE, "icao24": "abcdef", "callsign": None}})
    body = client.get("/api/flights/latest").json()
    assert body["type"] == "FeatureCollection" and body["time"] == t + 60
    assert len(body["features"]) == 2
    f = next(f for f in body["features"] if f["properties"]["icao24"] == "4caf28")
    assert f["geometry"] == {"type": "Point", "coordinates": [6.289, 55.6628]}
    assert f["properties"] == {"icao24": "4caf28", "callsign": "RYR2KK", "country": "Ireland",
                               "track": 99.25, "altitude": 11011, "velocity": 256, "verticalRate": -3.25,
                               "onGround": False, "squawk": "1000", "seenAt": "2026-11-25T12:00:00.000Z"}
    nameless = next(f for f in body["features"] if f["properties"]["icao24"] == "abcdef")
    assert nameless["properties"]["callsign"] == "abcdef"   # falls back to icao24
    actual(f"time={body['time']}, {len(body['features'])} features, sample {f['properties']}")


def test_snapshot_at_or_before(client, redis_db, actual):
    """FT-API-04: Snapshot lookup for a slider position
    Objective: A slider position between snapshots shows the closest earlier snapshot (ships: 5-minute buckets).
    Steps: Store ship snapshots at t and t+300; GET /api/ships/{t+299}, /api/ships/{t+300}, /api/ships/{t-1}.
    Expected: time t, t+300, and an empty FeatureCollection with time null."""
    t = 1795281300
    put_snapshot(redis_db, "ships", t, {"265520430": SHIP})
    put_snapshot(redis_db, "ships", t + 300, {"265520430": {**SHIP, "latitude": 59.4}})
    got = [client.get(f"/api/ships/{ts}").json() for ts in (t + 299, t + 300, t - 1)]
    assert [g["time"] for g in got] == [t, t + 300, None]
    assert got[1]["features"][0]["geometry"]["coordinates"] == [18.08, 59.4]
    assert got[2]["features"] == []
    p = got[0]["features"][0]["properties"]
    assert p == {"mmsi": 265520430, "name": "VAXO", "speed": 0.1, "heading": 216.0, "navStatus": 5,
                 "course": 214.5, "seenAt": "2026-11-25T12:00:00.000Z"}
    actual(f"times {[g['time'] for g in got]}; properties {p}")


def test_empty_redis(client, actual):
    """FT-API-05: API works before any data has arrived
    Objective: A fresh stack (empty Redis) must not produce server errors.
    Steps: GET /api/flights/latest, /api/ships/latest, /api/flights/timestamps on an empty Redis.
    Expected: HTTP 200, empty FeatureCollections with time null, empty timestamp list."""
    a = client.get("/api/flights/latest")
    b = client.get("/api/ships/latest")
    c = client.get("/api/flights/timestamps")
    assert (a.status_code, b.status_code, c.status_code) == (200, 200, 200)
    assert a.json() == {"type": "FeatureCollection", "time": None, "features": []}
    assert b.json()["features"] == [] and c.json() == {"timestamps": []}
    actual("all 200, empty collections")


def test_invalid_timestamp(client, actual):
    """FT-API-06: Invalid timestamp is rejected
    Objective: Input validation on the path parameter.
    Steps: GET /api/flights/yesterday.
    Expected: HTTP 422 (validation error), not 500."""
    r = client.get("/api/flights/yesterday")
    assert r.status_code == 422
    actual(f"HTTP {r.status_code}")


def test_latest_trains_geojson(client, redis_db, actual):
    """FT-API-07: Latest Finnish trains as GeoJSON
    Objective: The trains map layer receives Finnish rail GPS snapshots from Redis.
    Steps: Store a trains snapshot in Redis; GET /api/trains/latest.
    Expected: HTTP 200 FeatureCollection with trainNumber, trainId, and rounded speed."""
    t = 1795281420
    put_snapshot(redis_db, "trains", t, {"2026-11-25_27": TRAIN})
    body = client.get("/api/trains/latest").json()
    assert body["time"] == t and len(body["features"]) == 1
    f = body["features"][0]
    assert f["geometry"] == {"type": "Point", "coordinates": [24.94, 60.17]}
    assert f["properties"] == {"trainId": "2026-11-25_27", "trainNumber": 27, "speed": 142, "accuracy": 5.0, "seenAt": "2026-11-25T12:00:00.000Z"}
    actual(f"time={t}, feature={f['properties']}")


def test_latest_vehicles_geojson(client, redis_db, actual):
    """FT-API-08: Latest Norwegian Entur vehicles as GeoJSON
    Objective: The NO transit layer receives Entur vehicle snapshots with delay in minutes.
    Steps: Store a valid delayed vehicle and an invalid-delay vehicle; GET /api/vehicles/latest.
    Expected: HTTP 200 FeatureCollection with delayMin=4.0 for the valid vehicle and delayMin=None for the invalid one."""
    t = 1795281300
    put_snapshot(redis_db, "vehicles", t, {
        "RUT:Vehicle:1001": VEHICLE,
        "RUT:Vehicle:1002": {**VEHICLE, "vehicle_id": "RUT:Vehicle:1002", "delay_s": 99999.0, "delay_valid": False},
    })
    body = client.get("/api/vehicles/latest").json()
    assert body["time"] == t and len(body["features"]) == 2
    by_id = {f["properties"]["vehicleId"]: f["properties"] for f in body["features"]}
    assert by_id["RUT:Vehicle:1001"]["delayMin"] == 4.0
    assert by_id["RUT:Vehicle:1002"]["delayMin"] is None
    actual(f"time={t}, count=2, valid delayMin={by_id['RUT:Vehicle:1001']['delayMin']}")


def test_latest_weather_geojson(client, redis_db, actual):
    """FT-API-09: Latest Nordic weather observations as GeoJSON
    Objective: The weather map layer receives city weather snapshots from Redis.
    Steps: Store a Helsinki weather snapshot; GET /api/weather/latest.
    Expected: HTTP 200 FeatureCollection with locationId, country, temperatureC, and windSpeedKmh."""
    t = 1795281000
    put_snapshot(redis_db, "weather", t, {"helsinki": WEATHER})
    body = client.get("/api/weather/latest").json()
    assert body["time"] == t and len(body["features"]) == 1
    p = body["features"][0]["properties"]
    assert p["locationId"] == "helsinki" and p["temperatureC"] == -2.5 and p["windSpeedKmh"] == 18.0
    actual(f"time={t}, city={p['locationId']}, temp={p['temperatureC']}")


def test_predicted_delays(client, redis_db, actual):
    """FT-API-10: Predicted delays of running trains
    Objective: The application can show the model's delay forecast and late probability per train.
    Steps: Store one scored train with two predictions; GET /api/delays/latest.
    Expected: one Point at the next stop with lastDelay, maxLateProbability = 0.62 and both predictions in order."""
    stop = {"horizon_k": 1, "target_station": "TPE", "target_scheduled_time": "2026-12-18T15:20:00.000Z",
            "target_latitude": 61.5, "target_longitude": 23.77, "predicted_delay_min": 2.4,
            "late_probability": 0.31, "late_alert": False}
    put_snapshot(redis_db, "delays", 1795281420, {"t": {
        "train_id": "2026-12-18_27", "train_number": 27, "train_category": "Long-distance", "last_station": "HL",
        "last_delay_min": 2, "predictions": [stop, {**stop, "horizon_k": 2, "late_probability": 0.62, "late_alert": True}]}})
    f = client.get("/api/delays/latest").json()["features"][0]
    assert f["geometry"]["coordinates"] == [23.77, 61.5]
    assert (f["properties"]["lastDelay"], f["properties"]["maxLateProbability"]) == (2, 0.62)
    assert [(p["stopsAhead"], p["alert"]) for p in f["properties"]["predictions"]] == [(1, False), (2, True)]
    actual(f["properties"]["predictions"][0])


def test_new_snapshot_is_not_empty(client, redis_db, actual):
    """FT-API-11: A snapshot that has just started does not empty the map
    Objective: At the start of a 5-minute bucket only a few ships have reported (live test of 21 Dec 2026: 406 instead of 4,409).
    Steps: Store 3 ships at t and 1 of them, moved, at t+300; GET /api/ships/latest. Repeat with the newer snapshot at t+900 only.
    Expected: 3 ships, the moved one at its new position; after a gap of more than one bucket no old ships are shown."""
    t = 1795281300
    ships = {str(i): {**SHIP, "mmsi": i} for i in (1, 2, 3)}
    put_snapshot(redis_db, "ships", t, ships)
    put_snapshot(redis_db, "ships", t + 300, {"1": {**SHIP, "mmsi": 1, "latitude": 60.0}})
    got = client.get("/api/ships/latest").json()
    lat = {f["properties"]["mmsi"]: f["geometry"]["coordinates"][1] for f in got["features"]}
    assert got["time"] == t + 300 and lat == {1: 60.0, 2: 59.33, 3: 59.33}
    put_snapshot(redis_db, "ships", t + 900, {"1": SHIP})
    after_gap = len(client.get("/api/ships/latest").json()["features"])
    assert after_gap == 1
    actual(f"3 ships after the bucket change, {after_gap} after a gap")


def test_new_build_is_picked_up(tmp_path, actual):
    """FT-API-12: Browsers load a new dashboard build
    Objective: After a rebuild the browser must not keep the cached page with the old bundle (found in the live test of 21 Dec 2026).
    Steps: Serve a folder with index.html and assets/app.js; GET /, /some/route and /assets/app.js.
    Expected: Cache-Control no-cache for both pages, no such header for the hashed bundle."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.spa import SPAStaticFiles
    (tmp_path / "assets").mkdir()
    (tmp_path / "index.html").write_text("page")
    (tmp_path / "assets" / "app.js").write_text("js")
    app = FastAPI()
    app.mount("/", SPAStaticFiles(directory=tmp_path, html=True))
    got = [TestClient(app).get(u) for u in ("/", "/some/route", "/assets/app.js")]
    assert [g.status_code for g in got] == [200, 200, 200]
    assert [g.headers.get("cache-control") for g in got] == ["no-cache", "no-cache", None]
    actual("pages: no-cache; bundle: cacheable")


def test_forecast_positions(client, redis_db, actual):
    """FT-API-13: Estimated train positions in the future part of the time slider
    Objective: The slider shows where running trains will be, using predicted instead of scheduled arrival times.
    Steps: Train at (24, 60) at 12:00; stop A (25, 60) scheduled 12:08, predicted 2 min late; stop B (25, 61) scheduled 12:20, on time. GET /api/delays/forecast for 12:05, 12:15 and 12:30. Repeat with predictions older than one hour.
    Expected: 12:05 halfway to A; 12:15 halfway from A to B; 12:30 no train (journey or horizon ended); no trains from old predictions."""
    t = 1797850800                                         # 2026-12-21 11:00 UTC = 12:00 in Warsaw
    stop = lambda k, name, minute, lat, delay: {
        "horizon_k": k, "target_station": name, "target_scheduled_time": f"2026-12-21T11:{minute:02d}:00.000Z",
        "target_latitude": lat, "target_longitude": 25.0, "predicted_delay_min": delay, "late_probability": 0.2, "late_alert": False}
    row = {"train_id": "x_1", "train_number": 1, "train_category": "Long-distance", "last_station": "HKI",
           "last_delay_min": 1, "predictions": [stop(1, "A", 8, 60.0, 2.0), stop(2, "B", 20, 61.0, 0.0)]}
    put_snapshot(redis_db, "trains", t, {"x_1": {**TRAIN, "train_id": "x_1", "longitude": 24.0, "latitude": 60.0}})
    put_snapshot(redis_db, "delays", t - 120, {"x_1": row})
    get = lambda minutes: client.get(f"/api/delays/forecast/{t + 60 * minutes}").json()["features"]
    first, second = get(5)[0], get(15)[0]
    assert first["geometry"]["coordinates"] == [24.5, 60.0] and first["properties"]["nextStation"] == "A"
    assert first["properties"]["nextDelay"] == 2.0
    assert second["geometry"]["coordinates"] == [25.0, 60.5] and second["properties"]["nextStation"] == "B"
    assert get(30) == []
    put_snapshot(redis_db, "trains", t + 7200, {"x_1": {**TRAIN, "train_id": "x_1"}})
    assert client.get(f"/api/delays/forecast/{t + 7500}").json()["features"] == []
    actual("12:05 -> [24.5, 60.0], 12:15 -> [25.0, 60.5], 12:30 -> none, old predictions -> none")


class FakeRuns:
    def __init__(self, runs: dict[int, list[dict]]):
        self.runs = runs

    def train_runs(self, train_number: int, limit: int) -> list[dict]:
        return self.runs.get(train_number, [])[:limit]


def test_train_history(monkeypatch, actual):
    """FT-API-14: Run history of a train from the serving layer
    Objective: The train card shows how the same train number ran on earlier days (Cassandra table train_runs).
    Steps: Serve two stored runs of train 1 (newest first) through a stand-in for Cassandra; GET /api/trains/1/history, /api/trains/1/history?limit=1 and /api/trains/2/history. Repeat with Cassandra unreachable.
    Expected: both runs in order with camelCase fields; limit 1 gives the newest; an unknown train gives an empty list; unreachable Cassandra gives HTTP 503, not 500."""
    run = lambda day, final: {"departure_date": day, "train_category": "Long-distance", "first_station": "HKI",
                              "last_station": "TPE", "arrivals": 5, "late_arrivals": 2, "mean_delay_min": 2.4,
                              "max_delay_min": 6, "final_delay_min": final}
    app.dependency_overrides[history.get_runs] = lambda: FakeRuns({1: [run("2026-12-21", 4), run("2026-12-20", 0)]})
    c = TestClient(app)
    body = c.get("/api/trains/1/history").json()
    newest = c.get("/api/trains/1/history?limit=1").json()["runs"]
    unknown = c.get("/api/trains/2/history").json()
    app.dependency_overrides.clear()

    def unreachable():
        raise ConnectionError("no host available")
    monkeypatch.setattr(history, "_cassandra", unreachable)
    down = c.get("/api/trains/1/history").status_code

    assert [r["date"] for r in body["runs"]] == ["2026-12-21", "2026-12-20"]
    assert body["runs"][0] == {"date": "2026-12-21", "category": "Long-distance", "firstStation": "HKI", "lastStation": "TPE",
                               "arrivals": 5, "lateArrivals": 2, "meanDelay": 2.4, "maxDelay": 6, "finalDelay": 4}
    assert [r["date"] for r in newest] == ["2026-12-21"] and unknown == {"trainNumber": 2, "runs": []} and down == 503
    actual(f"{len(body['runs'])} runs newest first; limit 1 -> {newest[0]['date']}; unknown train -> []; Cassandra down -> {down}")

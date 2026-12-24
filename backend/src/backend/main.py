import logging

from fastapi import FastAPI

from backend.api import config, delays, flights, history, ships, trains, vehicles, weather
from backend.settings import get_settings
from backend.spa import SPAStaticFiles

logger = logging.getLogger("uvicorn.error")
settings = get_settings()

app = FastAPI(title="TravelRadar API")

app.include_router(config.router, prefix="/api", tags=["config"])
app.include_router(flights.router, prefix="/api", tags=["flights"])
app.include_router(ships.router, prefix="/api", tags=["ships"])
app.include_router(trains.router, prefix="/api", tags=["trains"])
app.include_router(history.router, prefix="/api", tags=["trains"])
app.include_router(vehicles.router, prefix="/api", tags=["vehicles"])
app.include_router(delays.router, prefix="/api", tags=["delays"])
app.include_router(weather.router, prefix="/api", tags=["weather"])

if settings.static_dir.is_dir():
    app.mount("/", SPAStaticFiles(directory=settings.static_dir, html=True), name="frontend")
else:
    logger.warning("Static dir %s not found, frontend not served", settings.static_dir)

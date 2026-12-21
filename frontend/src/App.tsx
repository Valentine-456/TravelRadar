import { Alert, Box, CircularProgress, Paper, Stack, Typography } from '@mui/material'
import type { FeatureCollection, Point } from 'geojson'
import { useMemo, useState } from 'react'
import Map, { Layer, Popup, Source } from 'react-map-gl/mapbox'
import type { MapMouseEvent } from 'mapbox-gl'
import { ControlsPanel } from './components/ControlsPanel'
import { DataAreaMask } from './components/DataAreaMask'
import { DetailCard, type Selected } from './components/DetailCard'
import { PLANES_LAYER_ID, PlanesLayer } from './components/PlanesLayer'
import { SHIPS_LAYER_ID, ShipsLayer } from './components/ShipsLayer'
import { StatTile } from './components/StatTile'
import { TimelineSlider } from './components/TimelineSlider'
import { TRAINS_LAYER_ID, TrainsLayer } from './components/TrainsLayer'
import { VEHICLES_LAYER_ID, VehiclesLayer } from './components/VehiclesLayer'
import { WEATHER_LAYER_ID, WeatherLayer } from './components/WeatherLayer'
import { useConfig } from './config'
import { forecastTrains, useDelays, useForecast, withDelays } from './api/delays'
import { emptyFlights, useFlights } from './api/flights'
import { emptyShips, useShips } from './api/ships'
import { useTimelineRange } from './api/timeline'
import { emptyTrains, useTrains } from './api/trains'
import { emptyVehicles, useVehicles } from './api/vehicles'
import { emptyWeather, useWeather } from './api/weather'
import { FORECAST_COLOR } from './format'
import { useMapLimits } from './mapArea'
import { useLayers, type LayerKey } from './store/layers'
import { useTimeline } from './store/timeline'

/** What was clicked. Its position and values are looked up in the snapshot shown, so the popup follows it. */
type Selection = { layer: LayerKey; id: string | number }

const CLICKABLE: Record<string, { layer: LayerKey; id: string }> = {
  [PLANES_LAYER_ID]: { layer: 'flights', id: 'icao24' },
  [SHIPS_LAYER_ID]: { layer: 'ships', id: 'mmsi' },
  [TRAINS_LAYER_ID]: { layer: 'trains', id: 'trainId' },
  [VEHICLES_LAYER_ID]: { layer: 'vehicles', id: 'vehicleId' },
  [WEATHER_LAYER_ID]: { layer: 'weather', id: 'locationId' },
}
const CLICKABLE_LAYERS = Object.keys(CLICKABLE)
/** Icons are about 10 px wide when zoomed out, so a click this close (px) also counts. */
const CLICK_TOLERANCE = 6

export default function App() {
  const { data: config, isLoading } = useConfig()
  const [selected, setSelected] = useState<Selection | null>(null)
  const [hovering, setHovering] = useState(false)
  const layers = useLayers((s) => s.visible)
  const selectedTime = useTimeline((s) => s.selected)
  const { now } = useTimelineRange()
  const limits = useMapLimits()

  // right of "now" only our predictions exist, and those are for Finnish trains
  const inFuture = selectedTime !== null && now !== null && selectedTime > now
  const visible = inFuture
    ? { flights: false, ships: false, trains: layers.trains, vehicles: false, weather: false, heatmap: false }
    : layers

  const { data: flights } = useFlights(selectedTime, visible.flights)
  const { data: ships } = useShips(selectedTime, visible.ships)
  const { data: gpsTrains } = useTrains(selectedTime, layers.trains && !inFuture)
  const { data: delays } = useDelays(selectedTime, layers.trains && !inFuture)
  const { data: forecast } = useForecast(selectedTime ?? 0, layers.trains && inFuture)
  const { data: vehicles } = useVehicles(selectedTime, visible.vehicles || visible.heatmap)
  const { data: weather } = useWeather(selectedTime, visible.weather)

  const trains = useMemo(() => {
    const data = inFuture ? forecastTrains(forecast) : gpsTrains && withDelays(gpsTrains, delays)
    if (!data) return undefined
    const shownAt = data.time ?? 0
    return { ...data, features: data.features.map((f) => ({ ...f, properties: { ...f.properties, shownAt } })) }
  }, [inFuture, forecast, gpsTrains, delays])

  const delayHeatmap = useMemo<FeatureCollection<Point, { delayMin: number }>>(() => {
    const features = (vehicles?.features ?? [])
      .filter((f) => f.properties.delayValid && (f.properties.delayMin ?? 0) > 0)
      .map((f) => ({
        type: 'Feature' as const,
        geometry: f.geometry,
        properties: { delayMin: f.properties.delayMin ?? 0 },
      }))
    return { type: 'FeatureCollection', features }
  }, [vehicles])

  const stats = useMemo(() => {
    const planeCount = flights?.features.length ?? 0
    const shipCount = ships?.features.length ?? 0
    const trainFeatures = trains?.features ?? []
    const trainDelays = trainFeatures.map((f) => f.properties.delayMin).filter((d) => typeof d === 'number')
    const trainLatePct = trainDelays.length
      ? Math.round((trainDelays.filter((d) => d >= 3).length / trainDelays.length) * 100)
      : null
    const vehicleFeatures = vehicles?.features ?? []
    const validDelays = vehicleFeatures.filter((f) => f.properties.delayValid && f.properties.delayMin !== null)
    const lateCount = validDelays.filter((f) => (f.properties.delayMin ?? 0) >= 3).length
    const latePct = validDelays.length ? Math.round((lateCount / validDelays.length) * 100) : null
    return { planeCount, shipCount, trainCount: trainFeatures.length, trainLatePct, vehicleCount: vehicleFeatures.length, latePct }
  }, [flights, ships, trains, vehicles])

  const onClick = (e: MapMouseEvent) => {
    const { x, y } = e.point
    const layers = CLICKABLE_LAYERS.filter((id) => e.target.getLayer(id))
    const near = (r: number) => e.target.queryRenderedFeatures([[x - r, y - r], [x + r, y + r]], { layers })
    const feature = near(0)[0] ?? near(CLICK_TOLERANCE)[0]
    const target = feature?.layer && CLICKABLE[feature.layer.id]
    setSelected(target ? { layer: target.layer, id: feature.properties?.[target.id] } : null)
  }

  const popup = useMemo<(Selected & { lng: number; lat: number }) | null>(() => {
    if (!selected) return null
    const find = <P, K extends string>(kind: K, data: FeatureCollection<Point, P> | undefined, id: keyof P) => {
      const f = data?.features.find((x) => x.properties[id] === selected.id)
      return f ? { kind, props: f.properties, lng: f.geometry.coordinates[0], lat: f.geometry.coordinates[1] } : null
    }
    switch (selected.layer) {
      case 'flights':
        return find('plane', flights, 'icao24')
      case 'ships':
        return find('ship', ships, 'mmsi')
      case 'trains':
        return find('train', trains, 'trainId')
      case 'vehicles':
        return find('vehicle', vehicles, 'vehicleId')
      case 'weather':
        return find('weather', weather, 'locationId')
      default:
        return null
    }
  }, [selected, flights, ships, trains, vehicles, weather])

  return (
    <Box sx={{ position: 'relative', width: '100vw', height: '100vh', overflow: 'hidden' }}>
      {isLoading ? (
        <Box sx={{ position: 'absolute', inset: 0, display: 'grid', placeItems: 'center' }}>
          <CircularProgress />
        </Box>
      ) : !config?.mapboxToken ? (
        <Box sx={{ position: 'absolute', inset: 0, display: 'grid', placeItems: 'center' }}>
          <Alert severity="warning">
            Mapbox token missing. Set MAPBOX_TOKEN on the backend or VITE_MAPBOX_TOKEN in .env.local.
          </Alert>
        </Box>
      ) : (
        <Map
          mapboxAccessToken={config.mapboxToken}
          initialViewState={{ longitude: 18, latitude: 62, zoom: Math.max(4, limits.minZoom) }}
          minZoom={limits.minZoom}
          maxBounds={limits.maxBounds}
          projection="mercator"
          dragRotate={false}
          maxPitch={0}
          mapStyle={config.mapboxStyle}
          style={{ position: 'absolute', inset: 0 }}
          interactiveLayerIds={CLICKABLE_LAYERS}
          cursor={hovering ? 'pointer' : 'grab'}
          onMouseEnter={() => setHovering(true)}
          onMouseLeave={() => setHovering(false)}
          onClick={onClick}
        >
          <DataAreaMask />
          <Source id="delays" type="geojson" data={delayHeatmap}>
            <Layer
              id="delays-heat"
              type="heatmap"
              layout={{ visibility: visible.heatmap ? 'visible' : 'none' }}
              paint={{
                'heatmap-weight': ['interpolate', ['linear'], ['get', 'delayMin'], 0, 0, 15, 1],
                'heatmap-intensity': ['interpolate', ['linear'], ['zoom'], 0, 1, 9, 3],
                'heatmap-radius': ['interpolate', ['linear'], ['zoom'], 0, 6, 9, 28],
                'heatmap-opacity': 0.75,
              }}
            />
          </Source>

          <WeatherLayer data={weather ?? emptyWeather} visible={visible.weather} />
          <VehiclesLayer data={vehicles ?? emptyVehicles} visible={visible.vehicles} />
          <TrainsLayer data={trains ?? emptyTrains} visible={visible.trains} />
          <ShipsLayer data={ships ?? emptyShips} visible={visible.ships} />
          <PlanesLayer data={flights ?? emptyFlights} visible={visible.flights} />

          {/* closeOnClick would remove the popup from the map on the click that selects the next object */}
          {selected && popup && visible[selected.layer] && (
            <Popup
              key={`${selected.layer}-${selected.id}`}
              longitude={popup.lng}
              latitude={popup.lat}
              closeOnClick={false}
              maxWidth="none"
              className="detail-popup"
              onClose={() => setSelected(null)}
            >
              <DetailCard selected={popup} />
            </Popup>
          )}
        </Map>
      )}

      <Paper elevation={8} sx={{ position: 'absolute', top: 16, left: 16, px: 2.5, py: 1.5 }}>
        <Typography variant="h6" sx={{ fontWeight: 700 }}>
          TravelRadar
        </Typography>
      </Paper>

      <Stack spacing={1.5} sx={{ position: 'absolute', top: 88, left: 16 }}>
        {inFuture ? (
          <Paper elevation={8} sx={{ p: 2, width: 220, borderLeft: `4px solid ${FORECAST_COLOR}` }}>
            <Typography variant="caption" sx={{ color: FORECAST_COLOR, fontWeight: 700 }}>
              Prediction
            </Typography>
            <Typography variant="h5" sx={{ fontWeight: 600 }}>{`${stats.trainCount} trains`}</Typography>
            {stats.trainLatePct !== null && (
              <Typography variant="body2">{`${stats.trainLatePct}% predicted ≥3 min late`}</Typography>
            )}
            <Typography variant="caption" color="text.secondary" sx={{ display: 'block', mt: 1 }}>
              Finnish passenger trains running now, at their estimated positions. A train disappears after its last
              predicted stop. The other sources have no predictions.
            </Typography>
          </Paper>
        ) : (
          <>
            <StatTile
              label="Flights / Ships"
              value={`${stats.planeCount.toLocaleString()} / ${stats.shipCount.toLocaleString()}`}
            />
            <StatTile
              label="FI Trains (Digitraffic)"
              value={stats.trainCount.toLocaleString()}
              delta={stats.trainLatePct !== null ? `${stats.trainLatePct}% of passenger trains ≥3 min late` : undefined}
            />
            <StatTile
              label="NO Transit (Entur)"
              value={stats.vehicleCount.toLocaleString()}
              delta={stats.latePct !== null ? `${stats.latePct}% delayed ≥3 min` : undefined}
            />
          </>
        )}
      </Stack>

      <Box sx={{ position: 'absolute', top: 16, right: 16 }}>
        <ControlsPanel />
      </Box>

      <Box sx={{ position: 'absolute', bottom: 24, left: '50%', transform: 'translateX(-50%)' }}>
        <TimelineSlider />
      </Box>
    </Box>
  )
}

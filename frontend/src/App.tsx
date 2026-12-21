import { Alert, Box, CircularProgress, Paper, Stack, Typography } from '@mui/material'
import type { FeatureCollection, Point } from 'geojson'
import { useMemo, useState } from 'react'
import Map, { Layer, Popup, Source } from 'react-map-gl/mapbox'
import type { MapMouseEvent } from 'mapbox-gl'
import { ControlsPanel } from './components/ControlsPanel'
import { PLANES_LAYER_ID, PlanesLayer, type PlaneProps } from './components/PlanesLayer'
import { SHIPS_LAYER_ID, ShipsLayer, type ShipProps } from './components/ShipsLayer'
import { StatTile } from './components/StatTile'
import { TimelineSlider } from './components/TimelineSlider'
import { TRAINS_LAYER_ID, TrainsLayer, type TrainProps } from './components/TrainsLayer'
import { VEHICLES_LAYER_ID, VehiclesLayer, type VehicleProps } from './components/VehiclesLayer'
import { WEATHER_LAYER_ID, WeatherLayer, type WeatherProps } from './components/WeatherLayer'
import { useConfig } from './config'
import { emptyFlights, useFlights } from './api/flights'
import { emptyShips, navStatusLabel, useShips } from './api/ships'
import { emptyTrains, useTrains } from './api/trains'
import { emptyVehicles, useVehicles } from './api/vehicles'
import { emptyWeather, useWeather } from './api/weather'
import { useLayers, type LayerKey } from './store/layers'
import { useTimeline } from './store/timeline'

type Selected = { lng: number; lat: number } & (
  | { kind: 'plane'; layer: LayerKey; props: PlaneProps }
  | { kind: 'ship'; layer: LayerKey; props: ShipProps }
  | { kind: 'train'; layer: LayerKey; props: TrainProps }
  | { kind: 'vehicle'; layer: LayerKey; props: VehicleProps }
  | { kind: 'weather'; layer: LayerKey; props: WeatherProps }
)

function formatDelay(delayMin: number | null, delayValid: boolean): string {
  if (!delayValid || delayMin === null || delayMin === undefined) return 'delay n/a'
  const sign = delayMin > 0 ? '+' : ''
  return `${sign}${delayMin} min`
}

function PopupContent({ selected }: { selected: Selected }) {
  switch (selected.kind) {
    case 'plane':
      return (
        <>
          <Typography variant="subtitle2" sx={{ color: 'black' }}>
            {selected.props.callsign}
          </Typography>
          <Typography variant="caption" sx={{ color: 'black', display: 'block' }}>
            {`${selected.props.altitude} m · ${selected.props.velocity} m/s`}
          </Typography>
        </>
      )
    case 'ship':
      return (
        <>
          <Typography variant="subtitle2" sx={{ color: 'black' }}>
            {selected.props.name}
          </Typography>
          <Typography variant="caption" sx={{ color: 'black', display: 'block' }}>
            {`${selected.props.speed} kn · ${navStatusLabel(selected.props.navStatus)}`}
          </Typography>
        </>
      )
    case 'train':
      return (
        <>
          <Typography variant="subtitle2" sx={{ color: 'black' }}>
            {`FI Train #${selected.props.trainNumber}`}
          </Typography>
          <Typography variant="caption" sx={{ color: 'black', display: 'block' }}>
            {`${selected.props.speed} km/h · ${selected.props.trainId}`}
          </Typography>
        </>
      )
    case 'vehicle':
      return (
        <>
          <Typography variant="subtitle2" sx={{ color: 'black' }}>
            {`${selected.props.mode} ${selected.props.line}`}
          </Typography>
          <Typography variant="caption" sx={{ color: 'black', display: 'block' }}>
            {`${formatDelay(selected.props.delayMin, selected.props.delayValid)}${selected.props.operator ? ` · ${selected.props.operator}` : ''}`}
          </Typography>
        </>
      )
    case 'weather':
      return (
        <>
          <Typography variant="subtitle2" sx={{ color: 'black', textTransform: 'capitalize' }}>
            {`${selected.props.locationId} (${selected.props.country ?? ''})`}
          </Typography>
          <Typography variant="caption" sx={{ color: 'black', display: 'block' }}>
            {`${selected.props.temperatureC ?? '–'}°C · wind ${selected.props.windSpeedKmh ?? '–'} km/h · snow ${selected.props.snowfallCm ?? 0} cm`}
          </Typography>
        </>
      )
  }
}

export default function App() {
  const { data: config, isLoading } = useConfig()
  const [selected, setSelected] = useState<Selected | null>(null)
  const visible = useLayers((s) => s.visible)
  const selectedTime = useTimeline((s) => s.selected)

  const { data: flights } = useFlights(selectedTime, visible.flights)
  const { data: ships } = useShips(selectedTime, visible.ships)
  const { data: trains } = useTrains(selectedTime, visible.trains)
  const { data: vehicles } = useVehicles(selectedTime, visible.vehicles || visible.heatmap)
  const { data: weather } = useWeather(selectedTime, visible.weather)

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
    const trainCount = trains?.features.length ?? 0
    const vehicleFeatures = vehicles?.features ?? []
    const validDelays = vehicleFeatures.filter((f) => f.properties.delayValid && f.properties.delayMin !== null)
    const lateCount = validDelays.filter((f) => (f.properties.delayMin ?? 0) >= 3).length
    const latePct = validDelays.length ? Math.round((lateCount / validDelays.length) * 100) : null
    return { planeCount, shipCount, trainCount, vehicleCount: vehicleFeatures.length, latePct }
  }, [flights, ships, trains, vehicles])

  const onClick = (e: MapMouseEvent) => {
    const feature = e.features?.[0]
    if (!feature) return setSelected(null)
    const layerId = feature.layer?.id
    if (layerId === SHIPS_LAYER_ID) {
      setSelected({ ...e.lngLat, kind: 'ship', layer: 'ships', props: feature.properties as ShipProps })
    } else if (layerId === PLANES_LAYER_ID) {
      setSelected({ ...e.lngLat, kind: 'plane', layer: 'flights', props: feature.properties as PlaneProps })
    } else if (layerId === TRAINS_LAYER_ID) {
      setSelected({ ...e.lngLat, kind: 'train', layer: 'trains', props: feature.properties as TrainProps })
    } else if (layerId === VEHICLES_LAYER_ID) {
      setSelected({ ...e.lngLat, kind: 'vehicle', layer: 'vehicles', props: feature.properties as VehicleProps })
    } else if (layerId === WEATHER_LAYER_ID) {
      setSelected({ ...e.lngLat, kind: 'weather', layer: 'weather', props: feature.properties as WeatherProps })
    }
  }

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
          initialViewState={{ longitude: 18, latitude: 62, zoom: 4 }}
          mapStyle={config.mapboxStyle}
          style={{ position: 'absolute', inset: 0 }}
          interactiveLayerIds={[
            PLANES_LAYER_ID,
            SHIPS_LAYER_ID,
            TRAINS_LAYER_ID,
            VEHICLES_LAYER_ID,
            WEATHER_LAYER_ID,
          ]}
          onClick={onClick}
        >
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

          {selected && visible[selected.layer] && (
            <Popup longitude={selected.lng} latitude={selected.lat} onClose={() => setSelected(null)}>
              <PopupContent selected={selected} />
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
        <StatTile
          label="Flights / Ships"
          value={`${stats.planeCount.toLocaleString()} / ${stats.shipCount.toLocaleString()}`}
        />
        <StatTile label="FI Trains (live)" value={stats.trainCount.toLocaleString()} />
        <StatTile
          label="NO Transit (Entur)"
          value={stats.vehicleCount.toLocaleString()}
          delta={stats.latePct !== null ? `${stats.latePct}% delayed ≥3m` : undefined}
        />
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

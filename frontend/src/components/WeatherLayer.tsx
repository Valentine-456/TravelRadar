import type { FeatureCollection, Point } from 'geojson'
import { Layer, Source } from 'react-map-gl/mapbox'
import { useMapIcon } from './useMapIcon'

export type WeatherProps = {
  locationId: string
  country: string | null
  temperatureC: number | null
  precipitationMm: number | null
  snowfallCm: number | null
  windSpeedKmh: number | null
  weatherCode: number | null
  windGustKmh?: number | null
  cloudCoverPct?: number | null
  seenAt?: string | null
}

export type Weather = FeatureCollection<Point, WeatherProps>

export const WEATHER_LAYER_ID = 'weather'

const CLOUD_SVG = `<svg xmlns="http://www.w3.org/2000/svg" width="48" height="48" viewBox="0 0 24 24"><path fill="#fff" d="M19.35 10.04A7.49 7.49 0 0 0 12 4C9.11 4 6.6 5.64 5.35 8.04A5.994 5.994 0 0 0 0 14c0 3.31 2.69 6 6 6h13c2.76 0 5-2.24 5-5 0-2.64-2.05-4.78-4.65-4.96z"/></svg>`

export function WeatherLayer({ data, visible = true }: { data: Weather; visible?: boolean }) {
  useMapIcon('weather-cloud', CLOUD_SVG)

  return (
    <Source id="weather" type="geojson" data={data}>
      <Layer
        id={WEATHER_LAYER_ID}
        type="symbol"
        layout={{
          visibility: visible ? 'visible' : 'none',
          'icon-image': 'weather-cloud',
          'icon-size': ['interpolate', ['linear'], ['zoom'], 3, 0.45, 8, 0.75],
          'icon-allow-overlap': true,
          'text-field': [
            'concat',
            ['get', 'locationId'],
            ' ',
            ['to-string', ['round', ['coalesce', ['get', 'temperatureC'], 0]]],
            '°C',
          ],
          'text-size': 11,
          'text-offset': [0, 1.5],
          'text-allow-overlap': true,
        }}
        paint={{
          'icon-color': '#74c0fc',
          'text-color': '#d0ebff',
          'text-halo-color': '#000000',
          'text-halo-width': 1.2,
        }}
      />
    </Source>
  )
}

import type { FeatureCollection, Point } from 'geojson'
import { Layer, Source } from 'react-map-gl/mapbox'
import { useMapIcon } from './useMapIcon'

export type VehicleProps = {
  vehicleId: string
  mode: string
  operator: string | null
  line: string
  lineName: string | null
  speed: number | null
  bearing: number | null
  delayS: number | null
  delayMin: number | null
  delayValid: boolean
  status: string | null
  occupancy?: string | null
  inCongestion?: boolean | null
  seenAt?: string | null
}

export type Vehicles = FeatureCollection<Point, VehicleProps>

export const VEHICLES_LAYER_ID = 'vehicles'

const BUS_SVG = `<svg xmlns="http://www.w3.org/2000/svg" width="48" height="48" viewBox="0 0 24 24"><path fill="#fff" d="M4 16c0 .88.39 1.67 1 2.22V20c0 .55.45 1 1 1h1c.55 0 1-.45 1-1v-1h8v1c0 .55.45 1 1 1h1c.55 0 1-.45 1-1v-1.78c.61-.55 1-1.34 1-2.22V6c0-3.5-3.58-4-8-4s-8 .5-8 4v10zm3.5 1c-.83 0-1.5-.67-1.5-1.5S6.67 14 7.5 14s1.5.67 1.5 1.5S8.33 17 7.5 17zm9 0c-.83 0-1.5-.67-1.5-1.5s.67-1.5 1.5-1.5 1.5.67 1.5 1.5-.67 1.5-1.5 1.5zm1.5-6H6V6h12v5z"/></svg>`
const RAIL_SVG = `<svg xmlns="http://www.w3.org/2000/svg" width="48" height="48" viewBox="0 0 24 24"><path fill="#fff" d="M12 2c-4 0-8 .5-8 4v9.5C4 17.43 5.57 19 7.5 19L6 20.5v.5h2.23l2-2H14l2 2h2v-.5L16.5 19c1.93 0 3.5-1.57 3.5-3.5V6c0-3.5-3.58-4-8-4zM7.5 17c-.83 0-1.5-.67-1.5-1.5S6.67 14 7.5 14s1.5.67 1.5 1.5S8.33 17 7.5 17zm3.5-7H6V6h5v4zm2 0V6h5v4h-5zm3.5 7c-.83 0-1.5-.67-1.5-1.5s.67-1.5 1.5-1.5 1.5.67 1.5 1.5-.67 1.5-1.5 1.5z"/></svg>`
const TRAM_SVG = `<svg xmlns="http://www.w3.org/2000/svg" width="48" height="48" viewBox="0 0 24 24"><path fill="#fff" d="M19 16.94V8.5c0-2.79-2.61-3.4-6.01-3.49l.76-1.51H17V2H7v1.5h4.75l-.76 1.52C7.86 5.11 5 5.73 5 8.5v8.44c0 1.45 1.19 2.66 2.59 2.97L6 21.5v.5h2.23l2-2H14l2 2h2v-.5L16.5 20h-.08c1.69 0 2.58-1.37 2.58-3.06zm-7 1.56c-.83 0-1.5-.67-1.5-1.5s.67-1.5 1.5-1.5 1.5.67 1.5 1.5-.67 1.5-1.5 1.5zm5-4.5H7V9h10v5z"/></svg>`
const FERRY_SVG = `<svg xmlns="http://www.w3.org/2000/svg" width="48" height="48" viewBox="0 0 24 24"><path fill="#fff" d="M20 21c-1.39 0-2.78-.47-4-1.32-2.44 1.71-5.56 1.71-8 0C6.78 20.53 5.39 21 4 21H2v2h2c1.38 0 2.74-.35 4-.99 2.52 1.29 5.48 1.29 8 0 1.26.65 2.62.99 4 .99h2v-2h-2zM3.95 19H4c1.6 0 3.02-.88 4-2 .98 1.12 2.4 2 4 2s3.02-.88 4-2c.98 1.12 2.4 2 4 2h.05l1.89-6.68c.08-.26.06-.54-.06-.78s-.34-.42-.6-.5L20 10.62V6c0-1.1-.9-2-2-2h-3V1H9v3H6c-1.1 0-2 .9-2 2v4.62l-1.29.42c-.26.08-.48.26-.6.5s-.15.52-.06.78L3.95 19zM6 6h12v3.97L12 8 6 9.97V6z"/></svg>`

export function VehiclesLayer({ data, visible = true }: { data: Vehicles; visible?: boolean }) {
  useMapIcon('no-bus', BUS_SVG)
  useMapIcon('no-rail', RAIL_SVG)
  useMapIcon('no-tram', TRAM_SVG)
  useMapIcon('no-ferry', FERRY_SVG)

  return (
    <Source id="vehicles" type="geojson" data={data}>
      <Layer
        id={VEHICLES_LAYER_ID}
        type="symbol"
        layout={{
          visibility: visible ? 'visible' : 'none',
          'icon-image': [
            'match',
            ['get', 'mode'],
            ['RAIL', 'METRO'],
            'no-rail',
            'TRAM',
            'no-tram',
            ['FERRY', 'WATER'],
            'no-ferry',
            'no-bus',
          ],
          'icon-size': ['interpolate', ['linear'], ['zoom'], 4, 0.2, 8, 0.42, 12, 0.65],
          'icon-allow-overlap': true,
          'text-field': ['step', ['zoom'], '', 10, ['get', 'line']],
          'text-size': 10,
          'text-offset': [0, 1.4],
        }}
        paint={{
          // Color-coded by delay: red >= 3 min, amber 1-3 min, green on-time, blue unknown
          'icon-color': [
            'case',
            ['!=', ['get', 'delayValid'], true],
            '#74c0fc',
            ['>=', ['coalesce', ['get', 'delayMin'], 0], 3],
            '#ff6b6b',
            ['>=', ['coalesce', ['get', 'delayMin'], 0], 1],
            '#fcc419',
            '#51cf66',
          ],
          'text-color': '#ffffff',
          'text-halo-color': '#000000',
          'text-halo-width': 1,
        }}
      />
    </Source>
  )
}

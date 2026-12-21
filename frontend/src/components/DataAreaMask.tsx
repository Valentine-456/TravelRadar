import type { Feature } from 'geojson'
import { Layer, Source } from 'react-map-gl/mapbox'
import { DATA_AREA } from '../mapArea'

const { west, south, east, north } = DATA_AREA
const mask: Feature = {
  type: 'Feature',
  properties: {},
  geometry: {
    type: 'Polygon',
    coordinates: [
      [[-180, -85], [180, -85], [180, 85], [-180, 85], [-180, -85]],
      [[west, south], [west, north], [east, north], [east, south], [west, south]],
    ],
  },
}

/** Shades everything outside the area we collect data for. */
export function DataAreaMask() {
  return (
    <Source id="data-area" type="geojson" data={mask}>
      <Layer id="data-area-mask" type="fill" paint={{ 'fill-color': '#05080c', 'fill-opacity': 0.72 }} />
    </Source>
  )
}

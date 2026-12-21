import type { FeatureCollection, Point } from 'geojson'
import { Layer, Source } from 'react-map-gl/mapbox'
import { useMapIcon } from './useMapIcon'

export type TrainProps = {
  trainId: string
  trainNumber: number
  speed: number
  accuracy: number | null
}

export type Trains = FeatureCollection<Point, TrainProps>

export const TRAINS_LAYER_ID = 'trains'

const TRAIN_SVG = `<svg xmlns="http://www.w3.org/2000/svg" width="48" height="48" viewBox="0 0 24 24"><path fill="#fff" d="M12 2c-4 0-8 .5-8 4v9.5C4 17.43 5.57 19 7.5 19L6 20.5v.5h2.23l2-2H14l2 2h2v-.5L16.5 19c1.93 0 3.5-1.57 3.5-3.5V6c0-3.5-3.58-4-8-4zM7.5 17c-.83 0-1.5-.67-1.5-1.5S6.67 14 7.5 14s1.5.67 1.5 1.5S8.33 17 7.5 17zm3.5-7H6V6h5v4zm2 0V6h5v4h-5zm3.5 7c-.83 0-1.5-.67-1.5-1.5s.67-1.5 1.5-1.5 1.5.67 1.5 1.5-.67 1.5-1.5 1.5z"/></svg>`

export function TrainsLayer({ data, visible = true }: { data: Trains; visible?: boolean }) {
  useMapIcon('train', TRAIN_SVG)

  return (
    <Source id="trains" type="geojson" data={data}>
      <Layer
        id={TRAINS_LAYER_ID}
        type="symbol"
        layout={{
          visibility: visible ? 'visible' : 'none',
          'icon-image': 'train',
          'icon-size': ['interpolate', ['linear'], ['zoom'], 3, 0.28, 9, 0.65],
          'icon-allow-overlap': true,
          'text-field': ['step', ['zoom'], '', 7, ['concat', 'FI ', ['to-string', ['get', 'trainNumber']]]],
          'text-size': 10,
          'text-offset': [0, 1.5],
        }}
        paint={{
          'icon-color': '#ff922b',
          'text-color': '#ffd8a8',
          'text-halo-color': '#000000',
          'text-halo-width': 1,
        }}
      />
    </Source>
  )
}

import type { FeatureCollection, Point } from 'geojson'
import { Layer, Source } from 'react-map-gl/mapbox'
import type { Prediction } from '../api/delays'
import { DELAY_COLORS } from '../format'
import { useMapIcon } from './useMapIcon'

export type TrainProps = {
  trainId: string
  trainNumber: number
  speed: number | null
  accuracy?: number | null
  seenAt?: string | null
  /** Time shown on the map (Unix seconds). */
  shownAt?: number
  /** From our scoring job; missing for cargo trains and trains without a recent arrival. */
  delayMin?: number | null
  category?: string
  trainType?: string | null
  commuterLine?: string | null
  lastStation?: string
  predictions?: Prediction[]
  madeAt?: number | null
  /** Set in the future part of the slider, where the position is an estimate. */
  forecast?: boolean
  nextStation?: string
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
          'icon-size': ['interpolate', ['linear'], ['zoom'], 3, 0.36, 9, 0.7],
          'icon-allow-overlap': true,
          'text-field': ['step', ['zoom'], '', 7, ['concat', 'FI ', ['to-string', ['get', 'trainNumber']]]],
          'text-size': 10,
          'text-offset': [0, 1.5],
        }}
        paint={{
          'icon-color': [
            'case',
            ['==', ['typeof', ['get', 'delayMin']], 'number'],
            ['step', ['get', 'delayMin'], DELAY_COLORS.onTime, 1, DELAY_COLORS.slight, 3, DELAY_COLORS.late],
            DELAY_COLORS.unknown,
          ],
          'icon-opacity': ['case', ['==', ['get', 'forecast'], true], 0.85, 1],
          'text-color': '#ffffff',
          'text-halo-color': '#000000',
          'text-halo-width': 1,
        }}
      />
    </Source>
  )
}

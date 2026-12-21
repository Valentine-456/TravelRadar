import { keepPreviousData, useQuery } from '@tanstack/react-query'
import type { TrainProps } from '../components/TrainsLayer'
import { getJson, useSnapshot, type Snapshot } from './snapshots'

/** How far the slider reaches into the future: 90 % of long-distance predictions end within 4 h 6 min. */
export const FORECAST_HOURS = 4
/** Predictions are renewed every 5 minutes; older ones than this are not shown. */
const MAX_AGE_S = 30 * 60

export type Prediction = {
  stopsAhead: number
  station: string
  scheduledTime: string
  delay: number
  lateProbability: number
  alert: boolean
}

export type DelayProps = {
  trainId: string
  trainNumber: number
  category: string
  trainType: string | null
  commuterLine: string | null
  lastStation: string
  lastDelay: number
  maxLateProbability: number
  predictions: Prediction[]
}

type ForecastProps = DelayProps & { forecast: true; nextStation: string; nextDelay: number }

export const useDelays = (timestamp: number | null, enabled: boolean) =>
  useSnapshot<DelayProps>('delays', timestamp, enabled)

export function useForecast(timestamp: number, enabled: boolean) {
  const minute = Math.round(timestamp / 60) * 60
  return useQuery({
    queryKey: ['delays', 'forecast', minute],
    queryFn: () => getJson<Snapshot<ForecastProps> & { madeAt: number | null }>(`/api/delays/forecast/${minute}`),
    staleTime: 30_000,
    refetchInterval: 30_000,
    placeholderData: keepPreviousData,
    enabled,
  })
}

/** Adds the measured delay and the predictions to the trains of the GPS feed. */
export function withDelays(trains: Snapshot<TrainProps>, delays: Snapshot<DelayProps> | undefined): Snapshot<TrainProps> {
  if (!delays?.time || !trains.time || Math.abs(trains.time - delays.time) > MAX_AGE_S) return trains
  const madeAt = delays.time
  const byId = new Map(delays.features.map((f) => [f.properties.trainId, f.properties]))
  return {
    ...trains,
    features: trains.features.map((f) => {
      const d = byId.get(f.properties.trainId)
      return d ? { ...f, properties: { ...f.properties, ...d, delayMin: d.lastDelay, madeAt } } : f
    }),
  }
}

export function forecastTrains(data: ReturnType<typeof useForecast>['data']): Snapshot<TrainProps> | undefined {
  if (!data) return undefined
  return {
    ...data,
    features: data.features.map((f) => ({
      ...f,
      properties: { ...f.properties, speed: null, delayMin: f.properties.nextDelay, madeAt: data.madeAt },
    })),
  }
}

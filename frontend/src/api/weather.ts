import type { WeatherProps } from '../components/WeatherLayer'
import { emptySnapshot, useSnapshot, type Snapshot } from './snapshots'

export type WeatherSnapshot = Snapshot<WeatherProps>

export const emptyWeather: WeatherSnapshot = emptySnapshot()

export const useWeather = (timestamp: number | null, enabled: boolean) =>
  useSnapshot<WeatherProps>('weather', timestamp, enabled)

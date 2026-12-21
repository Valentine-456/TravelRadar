import type { TrainProps } from '../components/TrainsLayer'
import { emptySnapshot, useSnapshot, useSnapshotTimestamps, type Snapshot } from './snapshots'

export type TrainsSnapshot = Snapshot<TrainProps>

export const emptyTrains: TrainsSnapshot = emptySnapshot()

export const useTrainTimestamps = () => useSnapshotTimestamps('trains')

export const useTrains = (timestamp: number | null, enabled: boolean) =>
  useSnapshot<TrainProps>('trains', timestamp, enabled)

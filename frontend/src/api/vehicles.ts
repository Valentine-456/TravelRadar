import type { VehicleProps } from '../components/VehiclesLayer'
import { emptySnapshot, useSnapshot, type Snapshot } from './snapshots'

export type VehiclesSnapshot = Snapshot<VehicleProps>

export const emptyVehicles: VehiclesSnapshot = emptySnapshot()

export const useVehicles = (timestamp: number | null, enabled: boolean) =>
  useSnapshot<VehicleProps>('vehicles', timestamp, enabled)

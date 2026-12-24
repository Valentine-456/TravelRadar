import { useQuery } from '@tanstack/react-query'
import { getJson } from './snapshots'

export type TrainRun = {
  date: string
  category: string
  firstStation: string
  lastStation: string
  arrivals: number
  lateArrivals: number
  meanDelay: number
  maxDelay: number
  finalDelay: number
}

/** Earlier runs of a train number, newest first (Cassandra serving layer, loaded once a day). */
export const useTrainHistory = (trainNumber: number, limit = 7) =>
  useQuery({
    queryKey: ['trains', trainNumber, 'history', limit],
    queryFn: () => getJson<{ trainNumber: number; runs: TrainRun[] }>(`/api/trains/${trainNumber}/history?limit=${limit}`),
    select: (data) => data.runs,
    staleTime: 10 * 60_000,
    retry: false,
  })

import { keepPreviousData, useQuery } from '@tanstack/react-query'
import type { FeatureCollection, Point } from 'geojson'
import { closestEarlier } from './timestamps'

export type Snapshot<P> = FeatureCollection<Point, P> & { time: number | null }

export type SnapshotResource = 'flights' | 'ships' | 'trains' | 'vehicles' | 'weather' | 'delays'

const REFRESH_MS = 30_000
/** Snapshots older than this no longer change, so they are fetched once. */
const FINAL_AFTER_S = 15 * 60

export async function getJson<T>(url: string): Promise<T> {
  const res = await fetch(url)
  if (!res.ok) throw new Error(`GET ${url} failed: ${res.status}`)
  return res.json()
}

export function emptySnapshot<P>(): Snapshot<P> {
  return { type: 'FeatureCollection', time: null, features: [] }
}

export function useSnapshotTimestamps(resource: SnapshotResource) {
  return useQuery({
    queryKey: [resource, 'timestamps'],
    queryFn: () => getJson<{ timestamps: number[] }>(`/api/${resource}/timestamps`),
    select: (data) => data.timestamps,
    refetchInterval: REFRESH_MS,
  })
}

/**
 * `timestamp === null` means live: the latest snapshot, refreshed regularly.
 * Otherwise the closest earlier snapshot of this resource. Resolving it here lets slider positions that
 * share a snapshot (ships and transit: 5 minutes) share one request.
 */
export function useSnapshot<P>(resource: SnapshotResource, timestamp: number | null, enabled: boolean) {
  const live = timestamp === null
  const { data: timestamps } = useSnapshotTimestamps(resource)
  const at = live ? null : timestamps ? closestEarlier(timestamps, timestamp) : timestamp
  return useQuery({
    queryKey: [resource, live ? 'latest' : at],
    queryFn: () =>
      live
        ? getJson<Snapshot<P>>(`/api/${resource}/latest`)
        : at === null
          ? emptySnapshot<P>()
          : getJson<Snapshot<P>>(`/api/${resource}/${at}`),
    staleTime: () => (!live && (at ?? 0) < Date.now() / 1000 - FINAL_AFTER_S ? Infinity : 0),
    refetchInterval: live ? REFRESH_MS : false,
    placeholderData: keepPreviousData,
    enabled,
  })
}

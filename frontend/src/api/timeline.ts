import { useMemo } from 'react'
import { useFlightTimestamps } from './flights'
import { useTrainTimestamps } from './trains'

/** First and newest recorded time (Unix seconds); everything later is prediction. */
export function useTimelineRange(): { first: number | null; now: number | null } {
  const { data: flights } = useFlightTimestamps()
  const { data: trains } = useTrainTimestamps()
  return useMemo(() => {
    const lists = [flights, trains].filter((l) => l !== undefined && l.length > 0) as number[][]
    if (!lists.length) return { first: null, now: null }
    return { first: Math.min(...lists.map((l) => l[0])), now: Math.max(...lists.map((l) => l[l.length - 1])) }
  }, [flights, trains])
}

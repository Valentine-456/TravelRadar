/** Largest value of the ascending list that is <= `target`, or null if there is none. */
export function closestEarlier(sorted: number[], target: number): number | null {
  let lo = 0
  let hi = sorted.length
  while (lo < hi) {
    const mid = (lo + hi) >> 1
    if (sorted[mid] <= target) lo = mid + 1
    else hi = mid
  }
  return lo > 0 ? sorted[lo - 1] : null
}

import { useEffect, useState } from 'react'

/** Area requested from OpenSky and AISStream (nifi/*.json); every other source lies inside it. */
export const DATA_AREA = { west: 4.5, south: 47, east: 32, north: 71.5 }

const mercatorY = (lat: number) => 0.5 - Math.log(Math.tan(Math.PI / 4 + (lat * Math.PI) / 360)) / (2 * Math.PI)
const latitude = (y: number) => (Math.atan(Math.exp((0.5 - y) * 2 * Math.PI)) * 360) / Math.PI - 90

export type MapLimits = { minZoom: number; maxBounds: [number, number, number, number] }

/**
 * Zoomed out completely, the data area just fits into the window. Its shape differs from the window's, so on
 * one axis some surroundings stay visible (shaded by DataAreaMask); the map cannot be moved further than that.
 */
export function mapLimits(width: number, height: number): MapLimits {
  const { west, east, south, north } = DATA_AREA
  const x = [(west + 180) / 360, (east + 180) / 360]
  const y = [mercatorY(north), mercatorY(south)]
  const scale = Math.min(width / (x[1] - x[0]), height / (y[1] - y[0])) // px per world width
  const half = (range: number[], size: number) => (Math.max(range[1] - range[0], size / scale) / 2) * 1.002
  const cx = (x[0] + x[1]) / 2
  const cy = (y[0] + y[1]) / 2
  const [hx, hy] = [half(x, width), half(y, height)]
  return {
    minZoom: Math.log2(scale / 512),
    maxBounds: [(cx - hx) * 360 - 180, latitude(cy + hy), (cx + hx) * 360 - 180, latitude(cy - hy)],
  }
}

export function useMapLimits(): MapLimits {
  const [limits, setLimits] = useState(() => mapLimits(window.innerWidth, window.innerHeight))
  useEffect(() => {
    const update = () => setLimits(mapLimits(window.innerWidth, window.innerHeight))
    window.addEventListener('resize', update)
    return () => window.removeEventListener('resize', update)
  }, [])
  return limits
}

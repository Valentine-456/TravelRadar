export const FORECAST_COLOR = '#b197fc'

/** Same limits as the map: late from 3 minutes. */
export const DELAY_COLORS = { onTime: '#51cf66', slight: '#fcc419', late: '#ff6b6b', unknown: '#74c0fc' }

export const delayColor = (min: number) => (min >= 3 ? DELAY_COLORS.late : min >= 1 ? DELAY_COLORS.slight : DELAY_COLORS.onTime)

export function delayText(min: number): string {
  const m = Math.round(min)
  return m === 0 ? 'On time' : `${m > 0 ? '+' : '−'}${Math.abs(m)} min`
}

export const compass = (degrees: number) => ['N', 'NE', 'E', 'SE', 'S', 'SW', 'W', 'NW'][Math.round((((degrees % 360) + 360) % 360) / 45) % 8]

/** "IN_PROGRESS" and "manySeatsAvailable" -> "In progress", "Many seats available" */
export function sentence(value: string): string {
  const words = value.replace(/([a-z])([A-Z])/g, '$1 $2').replace(/_/g, ' ').toLowerCase()
  return words.charAt(0).toUpperCase() + words.slice(1)
}

/** WMO weather codes used by Open-Meteo. */
export function weatherLabel(code: number | null): string | null {
  if (code === null || code === undefined) return null
  if (code === 0) return 'Clear sky'
  if (code <= 2) return 'Partly cloudy'
  if (code === 3) return 'Overcast'
  if (code <= 48) return 'Fog'
  if (code <= 57) return 'Drizzle'
  if (code <= 67) return 'Rain'
  if (code <= 77) return 'Snow'
  if (code <= 82) return 'Rain showers'
  if (code <= 86) return 'Snow showers'
  return 'Thunderstorm'
}

/** The first three digits of an MMSI give the flag state (ITU); the ones common in the area. */
const FLAGS: Record<string, number[]> = {
  Norway: [257, 258, 259], Sweden: [265, 266], Denmark: [219, 220], Finland: [230], Iceland: [251], 'Faroe Islands': [231],
  Germany: [211, 218], Netherlands: [244, 245, 246], Belgium: [205], France: [226, 227, 228], Poland: [261], Estonia: [276],
  Latvia: [275], Lithuania: [277], Russia: [273], 'United Kingdom': [232, 233, 234, 235], Ireland: [250], Spain: [224, 225],
  Italy: [247], Greece: [237, 239, 240, 241], Cyprus: [209, 210, 212], Malta: [215, 229, 248, 249, 256], Gibraltar: [236],
  'Portugal': [255, 263], Panama: [351, 352, 353, 354, 355, 356, 357, 370, 371, 372, 373], Liberia: [636, 637],
  'Marshall Islands': [538], Bahamas: [308, 309, 311], 'Antigua and Barbuda': [304, 305], Barbados: [314],
  'Hong Kong': [477], Singapore: [563, 564, 565, 566],
}
const FLAG_BY_MID = new Map(Object.entries(FLAGS).flatMap(([country, mids]) => mids.map((m) => [m, country] as const)))

export function flagState(mmsi: number): string | null {
  const country = FLAG_BY_MID.get(Math.floor(mmsi / 1_000_000))
  return country ? `Flag: ${country}` : null
}

import DirectionsBoatIcon from '@mui/icons-material/DirectionsBoat'
import DirectionsBusIcon from '@mui/icons-material/DirectionsBus'
import DirectionsRailwayIcon from '@mui/icons-material/DirectionsRailway'
import FlightIcon from '@mui/icons-material/Flight'
import TrainIcon from '@mui/icons-material/Train'
import TramIcon from '@mui/icons-material/Tram'
import WbCloudyIcon from '@mui/icons-material/WbCloudy'
import { Box, Divider, Stack, Typography } from '@mui/material'
import type { ReactNode } from 'react'
import type { Prediction } from '../api/delays'
import { useTrainHistory } from '../api/history'
import { navStatusLabel } from '../api/ships'
import stationNames from '../data/stationsFi.json'
import { compass, delayColor, delayText, flagState, FORECAST_COLOR, sentence, weatherLabel } from '../format'
import type { PlaneProps } from './PlanesLayer'
import type { ShipProps } from './ShipsLayer'
import type { TrainProps } from './TrainsLayer'
import type { VehicleProps } from './VehiclesLayer'
import type { WeatherProps } from './WeatherLayer'

export type Selected =
  | { kind: 'plane'; props: PlaneProps }
  | { kind: 'ship'; props: ShipProps }
  | { kind: 'train'; props: TrainProps }
  | { kind: 'vehicle'; props: VehicleProps }
  | { kind: 'weather'; props: WeatherProps }

type Fact = [label: string, value: ReactNode]

const station = (code: string) => (stationNames as Record<string, string>)[code] ?? code
const clock = (time: string | number | Date) =>
  new Date(time).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false })
const has = (v: unknown) => v !== null && v !== undefined && v !== ''
const unit = (v: number | null | undefined, u: string, digits = 0) => (has(v) ? `${(v as number).toFixed(digits)} ${u}` : null)

function Chip({ color, children }: { color: string; children: ReactNode }) {
  return (
    <Box
      component="span"
      sx={{ px: 1, py: 0.25, borderRadius: 1, fontSize: 12, fontWeight: 600, whiteSpace: 'nowrap', color, bgcolor: `${color}26` }}
    >
      {children}
    </Box>
  )
}

function Card(p: { icon: ReactNode; color: string; title: string; subtitle?: string | null; chip?: ReactNode; facts: Fact[]; children?: ReactNode; footer?: string | null }) {
  const facts = p.facts.filter(([, v]) => has(v))
  return (
    <Box sx={{ width: 300, color: 'text.primary' }}>
      <Stack direction="row" spacing={1.25} sx={{ alignItems: 'center', p: 1.5, pr: 4.5 }}>
        <Box sx={{ width: 36, height: 36, flexShrink: 0, borderRadius: 1.5, display: 'grid', placeItems: 'center', color: p.color, bgcolor: `${p.color}26` }}>
          {p.icon}
        </Box>
        <Box sx={{ minWidth: 0, flex: 1 }}>
          <Typography sx={{ fontWeight: 700, fontSize: 15, lineHeight: 1.25 }} noWrap title={p.title}>
            {p.title}
          </Typography>
          {p.subtitle && (
            <Typography variant="caption" color="text.secondary" noWrap sx={{ display: 'block' }} title={p.subtitle}>
              {p.subtitle}
            </Typography>
          )}
        </Box>
        {p.chip}
      </Stack>
      <Divider />
      {facts.length > 0 && (
        <Box sx={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 1.25, p: 1.5 }}>
          {facts.map(([label, value]) => (
            <Box key={label} sx={{ minWidth: 0 }}>
              <Typography variant="caption" color="text.secondary" sx={{ display: 'block', lineHeight: 1.3 }}>
                {label}
              </Typography>
              <Typography variant="body2" sx={{ fontWeight: 600 }}>
                {value}
              </Typography>
            </Box>
          ))}
        </Box>
      )}
      {p.children}
      {p.footer && (
        <Typography variant="caption" color="text.secondary" sx={{ display: 'block', px: 1.5, pb: 1.25 }}>
          {p.footer}
        </Typography>
      )}
    </Box>
  )
}

function Predictions({ stops }: { stops: Prediction[] }) {
  return (
    <Box sx={{ px: 1.5, pb: 1 }}>
      <Typography variant="caption" sx={{ color: FORECAST_COLOR, fontWeight: 700 }}>
        Our prediction
      </Typography>
      <Box component="table" sx={TABLE_SX}>
        <thead>
          <tr>
            <th>Stop</th>
            <th>Arrival</th>
            <th>Delay</th>
            <th title="Probability of arriving at least 3 minutes late">Late risk</th>
          </tr>
        </thead>
        <tbody>
          {stops.map((s) => (
            <tr key={`${s.stopsAhead}-${s.station}`}>
              <Box component="td" sx={{ maxWidth: 110, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }} title={station(s.station)}>
                {station(s.station)}
              </Box>
              <td title={`Timetable ${clock(s.scheduledTime)}`}>{clock(new Date(s.scheduledTime).getTime() + s.delay * 60_000)}</td>
              <Box component="td" sx={{ color: delayColor(s.delay), fontWeight: 600 }}>
                {delayText(s.delay)}
              </Box>
              <td>{Math.round(s.lateProbability * 100)} %</td>
            </tr>
          ))}
        </tbody>
      </Box>
    </Box>
  )
}

const TABLE_SX = {
  width: '100%',
  borderCollapse: 'collapse',
  fontSize: 12.5,
  '& td, & th': { py: 0.4, textAlign: 'right' },
  '& :is(td, th):first-of-type': { textAlign: 'left' },
  '& th': { color: 'text.secondary', fontWeight: 400, fontSize: 11 },
} as const

function EarlierRuns({ trainNumber }: { trainNumber: number }) {
  const { data: runs } = useTrainHistory(trainNumber)
  if (!runs?.length) return null
  const day = (d: string) => new Date(`${d}T12:00:00`).toLocaleDateString('en-GB', { weekday: 'short', day: 'numeric', month: 'short' })
  return (
    <Box sx={{ px: 1.5, pb: 1 }}>
      <Typography variant="caption" color="text.secondary" sx={{ fontWeight: 700 }}>
        Earlier runs
      </Typography>
      <Box component="table" sx={TABLE_SX}>
        <thead>
          <tr>
            <th>Day</th>
            <th title="Arrivals at least 3 minutes late">Late stops</th>
            <th>Mean</th>
            <th title="Delay at the last measured arrival">At last stop</th>
          </tr>
        </thead>
        <tbody>
          {runs.map((r) => (
            <tr key={r.date} title={`${station(r.firstStation)} to ${station(r.lastStation)}, ${r.arrivals} measured arrivals`}>
              <td>{day(r.date)}</td>
              <td>{`${r.lateArrivals} of ${r.arrivals}`}</td>
              <td>{delayText(Math.round(r.meanDelay))}</td>
              <Box component="td" sx={{ color: delayColor(r.finalDelay), fontWeight: 600 }}>
                {delayText(r.finalDelay)}
              </Box>
            </tr>
          ))}
        </tbody>
      </Box>
    </Box>
  )
}

function TrainCard({ p }: { p: TrainProps }) {
  const line = has(p.commuterLine) && p.commuterLine !== 'none' ? p.commuterLine : null
  const type = has(p.trainType) && p.trainType !== 'none' ? p.trainType : null
  const title = line ? `Line ${line} · ${p.trainNumber}` : type ? `${type} ${p.trainNumber}` : `Train ${p.trainNumber}`
  const known = p.delayMin !== null && p.delayMin !== undefined
  // the predictions can be some minutes old, so stops already reached at the time shown are left out
  const from = (p.shownAt ?? 0) * 1000
  const stops = (p.predictions ?? []).filter((s) => new Date(s.scheduledTime).getTime() + s.delay * 60_000 >= from)
  return (
    <Card
      icon={<TrainIcon />}
      color="#ff922b"
      title={title}
      subtitle={p.category ? `${p.category} train` : 'Finland'}
      chip={known && <Chip color={delayColor(p.delayMin as number)}>{delayText(p.delayMin as number)}</Chip>}
      facts={[
        ['Speed', unit(p.speed, 'km/h')],
        [p.forecast ? 'Next predicted stop' : 'Last station', p.forecast ? p.nextStation && station(p.nextStation) : p.lastStation && station(p.lastStation)],
        ['GPS time', p.seenAt && clock(p.seenAt)],
      ]}
      footer={
        p.forecast
          ? `Position is an estimate between predicted stops. Predicted at ${clock((p.madeAt ?? 0) * 1000)}.`
          : stops.length
            ? `Predicted at ${clock((p.madeAt ?? 0) * 1000)}.`
            : p.predictions
              ? 'No predicted stops left.'
              : 'No prediction: not a passenger train under way, or no recent arrival measured.'
      }
    >
      {stops.length > 0 && <Predictions stops={stops} />}
      <EarlierRuns trainNumber={p.trainNumber} />
    </Card>
  )
}

export function DetailCard({ selected }: { selected: Selected }) {
  switch (selected.kind) {
    case 'plane': {
      const p = selected.props
      const climb = p.verticalRate ?? 0
      const phase = p.onGround ? 'On ground' : climb > 1 ? 'Climbing' : climb < -1 ? 'Descending' : 'Level flight'
      return (
        <Card
          icon={<FlightIcon />}
          color="#ffd43b"
          title={p.callsign}
          subtitle={p.country}
          chip={has(p.onGround) && <Chip color="#ffd43b">{phase}</Chip>}
          facts={[
            ['Altitude', `${p.altitude.toLocaleString('en')} m`],
            ['Speed', `${Math.round(p.velocity * 3.6)} km/h`],
            ['Heading', `${compass(p.track)} (${Math.round(p.track)}°)`],
            ['Vertical speed', unit(p.verticalRate, 'm/s', 1)],
            ['Squawk', p.squawk],
            ['ICAO address', p.icao24.toUpperCase()],
          ]}
          footer={p.seenAt && `Position from ${clock(p.seenAt)}`}
        />
      )
    }
    case 'ship': {
      const p = selected.props
      return (
        <Card
          icon={<DirectionsBoatIcon />}
          color="#38d9a9"
          title={p.name || `MMSI ${p.mmsi}`}
          subtitle={flagState(p.mmsi)}
          chip={<Chip color="#38d9a9">{navStatusLabel(p.navStatus)}</Chip>}
          facts={[
            ['Speed', has(p.speed) ? `${p.speed} kn (${Math.round(p.speed * 1.852)} km/h)` : null],
            ['Heading', has(p.heading) ? `${compass(p.heading as number)} (${Math.round(p.heading as number)}°)` : null],
            ['Course', has(p.course) ? `${compass(p.course as number)} (${Math.round(p.course as number)}°)` : null],
            ['MMSI', p.mmsi],
          ]}
          footer={p.seenAt && `Position from ${clock(p.seenAt)}`}
        />
      )
    }
    case 'train':
      return <TrainCard p={selected.props} />
    case 'vehicle': {
      const p = selected.props
      const Icon = { RAIL: DirectionsRailwayIcon, METRO: DirectionsRailwayIcon, TRAM: TramIcon, FERRY: DirectionsBoatIcon, WATER: DirectionsBoatIcon }[p.mode] ?? DirectionsBusIcon
      const known = p.delayValid && p.delayMin !== null
      return (
        <Card
          icon={<Icon />}
          color="#74c0fc"
          title={`${sentence(p.mode)} ${p.line}`}
          subtitle={p.lineName}
          chip={known && <Chip color={delayColor(p.delayMin as number)}>{delayText(Math.round(p.delayMin as number))}</Chip>}
          facts={[
            ['Speed', unit(p.speed, 'km/h')],
            ['Heading', has(p.bearing) ? compass(p.bearing as number) : null],
            ['Status', p.status && sentence(p.status)],
            ['Seats', p.occupancy && !/^(noData|unknown)$/i.test(p.occupancy) ? sentence(p.occupancy) : null],
            ['Traffic', p.inCongestion === true ? 'In congestion' : p.inCongestion === false ? 'Free flowing' : null],
            ['Operator', p.operator?.split(':').pop()],
          ]}
          footer={[known ? 'Delay reported by the operator.' : 'The operator reports no delay.', p.seenAt && `Position from ${clock(p.seenAt)}.`].filter(Boolean).join(' ')}
        />
      )
    }
    case 'weather': {
      const p = selected.props
      return (
        <Card
          icon={<WbCloudyIcon />}
          color="#74c0fc"
          title={`${sentence(p.locationId)}${p.country ? `, ${p.country}` : ''}`}
          subtitle={weatherLabel(p.weatherCode)}
          chip={has(p.temperatureC) && <Chip color="#74c0fc">{`${p.temperatureC} °C`}</Chip>}
          facts={[
            ['Wind', unit(p.windSpeedKmh, 'km/h')],
            ['Gusts', unit(p.windGustKmh, 'km/h')],
            ['Precipitation', unit(p.precipitationMm, 'mm', 1)],
            ['Snowfall', unit(p.snowfallCm, 'cm', 1)],
            ['Cloud cover', unit(p.cloudCoverPct, '%')],
          ]}
          footer={p.seenAt && `Observed at ${clock(p.seenAt)}`}
        />
      )
    }
  }
}

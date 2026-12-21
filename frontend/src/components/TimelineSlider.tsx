import { Box, Button, Paper, Slider, Stack, Typography } from '@mui/material'
import { useEffect, useRef, useState } from 'react'
import { FORECAST_HOURS } from '../api/delays'
import { useTimelineRange } from '../api/timeline'
import { FORECAST_COLOR } from '../format'
import { useTimeline } from '../store/timeline'

/** While dragging, the map moves to the new time at most this often. */
const SCRUB_MS = 150
const HISTORY_COLOR = '#4dabf7'

function formatTime(timestamp: number) {
  return new Date(timestamp * 1000).toLocaleString([], { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit', hour12: false })
}

function ahead(seconds: number) {
  const min = Math.round(seconds / 60)
  return `+${min >= 60 ? `${Math.floor(min / 60)} h ` : ''}${min % 60} min`
}

/** Recorded history (blue) and, right of now, the time covered by our train predictions (violet). */
export function TimelineSlider() {
  const { first, now } = useTimelineRange()
  const { selected, setSelected } = useTimeline()
  const [drag, setDrag] = useState<number | null>(null)
  const timer = useRef<number | undefined>(undefined)
  const pending = useRef<number | null>(null)
  useEffect(() => () => window.clearTimeout(timer.current), [])

  if (first === null || now === null) {
    return (
      <Paper elevation={8} sx={{ px: 3, py: 1.5 }}>
        <Typography variant="body2">No data yet</Typography>
      </Paper>
    )
  }

  const end = now + FORECAST_HOURS * 3600
  const share = ((now - first) / (end - first)) * 100
  const value = Math.min(Math.max(drag ?? selected ?? now, first), end)
  const live = (drag ?? selected) === null || value === now
  const forecast = value > now

  // close to "now" the slider snaps to live
  const snap = (v: number) => (Math.abs(v - now) < Math.max(60, (end - first) * 0.008) ? now : v)
  const show = (v: number) => setSelected(v === now ? null : v)

  const scrub = (v: number) => {
    setDrag(v)
    pending.current = v
    if (timer.current !== undefined) return
    timer.current = window.setTimeout(() => {
      timer.current = undefined
      if (pending.current !== null) show(pending.current)
    }, SCRUB_MS)
  }
  const commit = (v: number) => {
    window.clearTimeout(timer.current)
    timer.current = undefined
    pending.current = null
    setDrag(null)
    show(v)
  }

  const color = forecast ? FORECAST_COLOR : HISTORY_COLOR
  return (
    <Paper elevation={8} sx={{ px: 3, pt: 1.5, pb: 1, width: 'min(820px, calc(100vw - 32px))' }}>
      <Stack direction="row" spacing={2.5} sx={{ alignItems: 'center' }}>
        <Button size="small" variant={live ? 'contained' : 'outlined'} color={live ? 'error' : 'primary'} onClick={() => setSelected(null)}>
          Live
        </Button>
        <Box sx={{ flex: 1 }}>
          <Slider
            aria-label="Time"
            min={first}
            max={end}
            step={60}
            value={value}
            track={false}
            marks={[{ value: now }]}
            onChange={(_, v) => scrub(snap(v as number))}
            onChangeCommitted={(_, v) => commit(snap(v as number))}
            valueLabelDisplay="auto"
            valueLabelFormat={formatTime}
            sx={{
              display: 'block',
              color,
              '& .MuiSlider-rail': {
                height: 6,
                opacity: 1,
                background: `linear-gradient(to right, ${HISTORY_COLOR} ${share}%, ${FORECAST_COLOR}80 ${share}%)`,
              },
              '& .MuiSlider-mark': { width: 2, height: 14, bgcolor: '#fff', opacity: 1 },
            }}
          />
          <Box sx={{ position: 'relative', height: 16, mt: -0.75, fontSize: 11, color: 'text.secondary' }}>
            <Box sx={{ position: 'absolute', left: 0 }}>{share > 22 ? 'Recorded' : ''}</Box>
            <Box sx={{ position: 'absolute', left: `${share}%`, transform: 'translateX(-50%)', color: '#fff' }}>now</Box>
            <Box sx={{ position: 'absolute', right: 0, color: FORECAST_COLOR }}>{`Prediction, ${FORECAST_HOURS} h`}</Box>
          </Box>
        </Box>
        <Box sx={{ minWidth: 112 }}>
          <Typography variant="body2" sx={{ fontVariantNumeric: 'tabular-nums' }}>
            {formatTime(value)}
          </Typography>
          <Typography variant="caption" sx={{ color: live ? 'text.secondary' : color }}>
            {live ? 'Live' : forecast ? ahead(value - now) : 'Recorded'}
          </Typography>
        </Box>
      </Stack>
    </Paper>
  )
}

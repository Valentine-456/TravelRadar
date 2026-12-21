import {
  Box,
  Divider,
  FormControlLabel,
  Paper,
  Stack,
  Switch,
  Typography,
} from '@mui/material'
import { useLayers, type LayerKey } from '../store/layers'

const layerMeta: { key: LayerKey; label: string; color: string }[] = [
  { key: 'flights', label: 'Flights (OpenSky)', color: '#ffffff' },
  { key: 'ships', label: 'Ships (AIS)', color: '#38d9a9' },
  { key: 'trains', label: 'FI Trains (Digitraffic)', color: '#ff922b' },
  { key: 'vehicles', label: 'NO Transit (Entur)', color: '#51cf66' },
  { key: 'weather', label: 'Weather (12 cities)', color: '#339af0' },
  { key: 'heatmap', label: 'NO Delay Heatmap', color: '#ff6b6b' },
]

export function ControlsPanel() {
  const { visible, toggle } = useLayers()

  return (
    <Paper elevation={8} sx={{ p: 2, width: 260 }}>
      <Typography variant="subtitle2" gutterBottom>
        Layers
      </Typography>
      <Stack>
        {layerMeta.map(({ key, label, color }) => (
          <FormControlLabel
            key={key}
            control={<Switch size="small" checked={visible[key]} onChange={() => toggle(key)} />}
            label={
              <Stack direction="row" spacing={1} sx={{ alignItems: 'center' }}>
                <Box sx={{ width: 9, height: 9, borderRadius: '50%', bgcolor: color }} />
                <Typography variant="body2">{label}</Typography>
              </Stack>
            }
          />
        ))}
      </Stack>

      <Divider sx={{ my: 1.5 }} />

      <Typography variant="caption" color="text.secondary" sx={{ display: 'block', mb: 0.5 }}>
        NO Transit delay color
      </Typography>
      <Stack direction="row" spacing={1.5} sx={{ flexWrap: 'wrap' }}>
        {[
          { label: '<1m', color: '#51cf66' },
          { label: '1–3m', color: '#fcc419' },
          { label: '≥3m', color: '#ff6b6b' },
          { label: 'n/a', color: '#74c0fc' },
        ].map((item) => (
          <Stack key={item.label} direction="row" spacing={0.5} sx={{ alignItems: 'center' }}>
            <Box sx={{ width: 8, height: 8, borderRadius: '50%', bgcolor: item.color }} />
            <Typography variant="caption" color="text.secondary">
              {item.label}
            </Typography>
          </Stack>
        ))}
      </Stack>
    </Paper>
  )
}

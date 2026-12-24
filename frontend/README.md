# Frontend

React + TypeScript map dashboard (Vite, Mapbox GL). The backend serves the built files and provides
the Mapbox token through `GET /api/config`.

```bash
npm ci
npm run dev       # http://localhost:5173, API calls go to the backend on port 8000
npm run build     # -> dist/, copied into backend/static (see the main README)
npm run lint
```

Without the backend, copy `.env.example` to `.env.local` and set the Mapbox token there.

| Path | Content |
| --- | --- |
| `src/App.tsx` | map, layers, selection and the detail card |
| `src/components/*Layer.tsx` | one map layer per source: planes, ships, Finnish trains, Entur vehicles, weather |
| `src/components/TimelineSlider.tsx` | time slider: recorded history (blue) and predicted train positions (violet) |
| `src/components/DetailCard.tsx` | details of the clicked object, including the predicted delays of a train |
| `src/api/` | one fetch hook per endpoint of the backend |
| `src/mapArea.ts`, `src/components/DataAreaMask.tsx` | data area, zoom limit and the shading outside it |

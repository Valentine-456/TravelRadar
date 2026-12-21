import { create } from 'zustand'

export type LayerKey = 'flights' | 'ships' | 'trains' | 'vehicles' | 'weather' | 'heatmap'

type LayersState = {
  visible: Record<LayerKey, boolean>
  toggle: (key: LayerKey) => void
}

export const useLayers = create<LayersState>((set) => ({
  visible: { flights: true, ships: true, trains: true, vehicles: true, weather: true, heatmap: false },
  toggle: (key) => set((s) => ({ visible: { ...s.visible, [key]: !s.visible[key] } })),
}))

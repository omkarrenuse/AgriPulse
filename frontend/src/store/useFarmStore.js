import { create } from "zustand"

const MAX_HISTORY = 60 // keep last 60 readings per farm on client

export const useFarmStore = create((set) => ({
  readings:  {},     // { [farmId]: SensorReading[] }
  latest:    {},     // { [farmId]: SensorReading }  latest single reading
  alerts:    [],     // Alert[]  (all farms, capped at 100)
  connected: false,

  addReading: (r) =>
    set((state) => {
      const prev = state.readings[r.farm_id] ?? []
      return {
        readings: {
          ...state.readings,
          [r.farm_id]: [...prev, r].slice(-MAX_HISTORY),
        },
        latest: { ...state.latest, [r.farm_id]: r },
      }
    }),

  addAlert: (alert) =>
    set((state) => {
      // Deduplicate by Timestamp + FarmID + Rule
      const key = `${alert.Timestamp}-${alert.FarmID}-${alert.Rule}`
      const exists = state.alerts.some(
        a => `${a.Timestamp}-${a.FarmID}-${a.Rule}` === key
      )
      if (exists) return state
      return { alerts: [alert, ...state.alerts].slice(0, 100) }
    }),

  setConnected: (connected) => set({ connected }),
}))

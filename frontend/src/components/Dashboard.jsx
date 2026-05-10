import { useMemo, useState, useEffect } from "react"
import { useLiveFeed } from "../hooks/useLiveFeed"
import { useFarmStore } from "../store/useFarmStore"
import useAuthStore from "../store/useAuthStore"
import SensorChart from "./SensorChart"
import StatCard from "./StatCard"
import AlertPanel from "./AlertPanel"
import WeatherPanel from "./WeatherPanel"
import FarmSidebar from "./FarmSidebar"
import YieldForecast from "./YieldForecast"
import PriceForecast from "./PriceForecast"
import AnomalyPanel from "./AnomalyPanel"
import AdminPanel from "./AdminPanel"
import NotificationToast from "./NotificationToast"

export default function Dashboard({ farms, selectedFarm, onSelectFarm, user, onLogout }) {
  useLiveFeed()

  const [showAdmin, setShowAdmin] = useState(false)
  const connected  = useFarmStore((s) => s.connected)
  const latest     = useFarmStore((s) => s.latest[selectedFarm?.id])
  const allAlerts  = useFarmStore((s) => s.alerts)
  const addAlert   = useFarmStore((s) => s.addAlert)
  const { authFetch } = useAuthStore()

  // Filter alerts for the currently selected farm
  const alerts = useMemo(
    () => allAlerts.filter((a) => a.FarmID === selectedFarm?.id),
    [allAlerts, selectedFarm?.id]
  )

  // On farm selection, fetch recent alerts from DB so we don't miss
  // alerts that fired before this browser session connected via WebSocket.
  useEffect(() => {
    if (!selectedFarm?.id) return
    authFetch(`http://localhost:8080/api/v1/farms/${selectedFarm.id}/alerts`)
      .then(async (r) => {
        const text = await r.text()
        if (!text) return
        try {
          const data = JSON.parse(text)
          if (Array.isArray(data)) data.forEach((a) => addAlert(a))
        } catch (_) {}
      })
      .catch(() => {})
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selectedFarm?.id])

  if (!selectedFarm) return null

  return (
    <div className="shell">
      <NotificationToast />
      <FarmSidebar
        farms={farms}
        selectedFarm={selectedFarm}
        onSelectFarm={onSelectFarm}
        connected={connected}
      />

      <main className="main">
        <header className="topbar">
          <div>
            <h1 className="farm-title">{selectedFarm.name}</h1>
            <p className="farm-meta">{selectedFarm.crop} · {selectedFarm.region}</p>
          </div>

          <div style={{ display:"flex", alignItems:"center", gap:10 }}>
            {/* WS status */}
            <div className="ws-badge" data-connected={String(connected)}>
              <span className="ws-dot" />
              {connected ? "Live" : "Reconnecting…"}
            </div>

            {/* Admin panel button — only for admin role */}
            {user?.role === "admin" && (
              <button className="admin-open-btn" onClick={() => setShowAdmin(true)}>
                ⚙ Manage
              </button>
            )}

            {/* User pill */}
            {user && (
              <div className="user-pill">
                <span>{user.name || user.email}</span>
                <span className={`user-role role-${user.role}`}>{user.role}</span>
                <button className="logout-btn" onClick={() => {
                  if (window.confirm("Sign out of AgriPulse?")) onLogout()
                }}>sign out</button>
              </div>
            )}
          </div>
        </header>

        {showAdmin && <AdminPanel onClose={() => setShowAdmin(false)} />}

        <section className="stats-grid">
          <StatCard label="Soil Moisture" value={latest?.soil_moisture} unit="%" icon="💧"
            warn={latest?.soil_moisture < 35} critical={latest?.soil_moisture < 20} />
          <StatCard label="Temperature"   value={latest?.temperature}   unit="°C" icon="🌡"
            warn={latest?.temperature > 38} critical={latest?.temperature > 42} />
          <StatCard label="Humidity"      value={latest?.humidity}      unit="%" icon="🌫" />
          <StatCard label="Soil pH"       value={latest?.soil_ph}       unit=""  icon="⚗️"
            warn={latest?.soil_ph < 5.5 || latest?.soil_ph > 8.0} />
        </section>

        <section className="charts-grid">
          <SensorChart farmId={selectedFarm.id} metric="soil_moisture" label="Soil Moisture %" color="#4ade80" />
          <SensorChart farmId={selectedFarm.id} metric="temperature"   label="Temperature °C"  color="#f97316" />
          <SensorChart farmId={selectedFarm.id} metric="humidity"      label="Humidity %"      color="#60a5fa" />
          <SensorChart farmId={selectedFarm.id} metric="soil_ph"       label="Soil pH"         color="#a78bfa" />
        </section>

        <AlertPanel alerts={alerts} />

        <WeatherPanel farm={selectedFarm} />

        {/* ── ML Intelligence Row ── */}
        <section className="ml-grid">
          <YieldForecast farm={selectedFarm} />
          <PriceForecast farm={selectedFarm} />
        </section>

        <AnomalyPanel farm={selectedFarm} />
      </main>
    </div>
  )
}

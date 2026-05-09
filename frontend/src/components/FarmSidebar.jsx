import { useFarmStore } from "../store/useFarmStore"

const CROP_ICON = {
  Wheat: "🌾", Cotton: "🌿", Rice: "🍚", Sugarcane: "🎋", Maize: "🌽",
}

export default function FarmSidebar({ farms, selectedFarm, onSelectFarm, connected }) {
  const latest = useFarmStore((s) => s.latest)
  const alerts = useFarmStore((s) => s.alerts)

  return (
    <aside className="sidebar">
      <div className="sidebar-header">
        <span className="logo">🌱 AgriPulse</span>
        <span className="sidebar-sub">10 farms monitored</span>
      </div>

      <nav className="farm-list">
        {farms.map((farm) => {
          const l = latest[farm.id]
          const farmAlerts = alerts.filter(a => a.FarmID === farm.id)
          const hasCritical = farmAlerts.some(a => a.Level === "CRITICAL")
          const hasWarning  = farmAlerts.some(a => a.Level === "WARNING")
          const isActive = farm.id === selectedFarm.id

          return (
            <button
              key={farm.id}
              className={`farm-btn ${isActive ? "active" : ""}`}
              onClick={() => onSelectFarm(farm)}
            >
              <span className="crop-icon">{CROP_ICON[farm.crop] ?? "🌱"}</span>
              <div className="farm-btn-info">
                <span className="farm-btn-name">{farm.name}</span>
                <span className="farm-btn-meta">{farm.crop} · {farm.region}</span>
                {l && (
                  <span className="farm-btn-reading">
                    💧{l.soil_moisture?.toFixed(1)}% · 🌡{l.temperature?.toFixed(1)}°C
                  </span>
                )}
              </div>
              {(hasCritical || hasWarning) && (
                <span className={`alert-badge ${hasCritical ? "critical" : "warning"}`}>
                  {hasCritical ? "!" : "·"}
                </span>
              )}
            </button>
          )
        })}
      </nav>

      <div className="sidebar-footer">
        <span className={`conn-status ${connected ? "ok" : "off"}`}>
          <span className="conn-dot" /> {connected ? "Connected" : "Offline"}
        </span>
      </div>
    </aside>
  )
}

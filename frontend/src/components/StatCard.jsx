export default function StatCard({ label, value, unit, icon, warn, critical }) {
  const display = value != null ? `${value.toFixed(2)}${unit}` : "—"
  const state = critical ? "critical" : warn ? "warn" : "ok"

  return (
    <div className={`stat-card state-${state}`}>
      <div className="stat-icon">{icon}</div>
      <div className="stat-body">
        <span className="stat-label">{label}</span>
        <span className="stat-value">{display}</span>
      </div>
      {state !== "ok" && (
        <span className="stat-pill">{critical ? "CRITICAL" : "WARNING"}</span>
      )}
    </div>
  )
}

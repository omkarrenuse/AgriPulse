export default function AlertPanel({ alerts }) {
  if (alerts.length === 0) return (
    <div className="alert-panel empty">
      <span>✅ No active alerts for this farm</span>
    </div>
  )

  return (
    <div className="alert-panel">
      <h3 className="alert-title">⚠ Active Alerts</h3>
      <div className="alert-list">
        {alerts.slice(0, 8).map((a, i) => (
          <div key={i} className={`alert-row level-${a.Level?.toLowerCase()}`}>
            <span className="alert-level">{a.Level}</span>
            <span className="alert-rule">{a.Rule?.replace(/_/g, " ")}</span>
            {/* Farm name is the primary identifier — shown prominently in accent colour */}
            <span className="alert-farm" title={a.FarmID}>
              {a.FarmName && a.FarmName !== a.FarmID ? a.FarmName : a.FarmID}
            </span>
            <span className="alert-val">
              {a.Value?.toFixed(2)} / threshold {a.Threshold?.toFixed(2)}
            </span>
            <span className="alert-time">
              {a.Timestamp ? new Date(a.Timestamp).toLocaleTimeString("en-IN") : ""}
            </span>
          </div>
        ))}
      </div>
    </div>
  )
}

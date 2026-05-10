import { useState, useEffect, useCallback } from "react"
import useAuthStore from "../store/useAuthStore"

const SEVERITY_COLOR = {
  normal:   "var(--green)",
  warning:  "var(--yellow)",
  critical: "var(--red)",
}

const SEVERITY_BG = {
  normal:   "rgba(74,222,128,0.08)",
  warning:  "rgba(251,191,36,0.08)",
  critical: "rgba(248,113,113,0.08)",
}

export default function AnomalyPanel({ farm }) {
  const { authFetch } = useAuthStore()
  const [data, setData]       = useState(null)
  const [loading, setLoading] = useState(false)
  const [error, setError]     = useState(null)
  const [hours, setHours]     = useState(24)
  const [expanded, setExpanded] = useState(null)

  const load = useCallback(() => {
    if (!farm?.id) return
    setLoading(true)
    setError(null)
    authFetch(
      `http://localhost:8080/api/v1/farms/${farm.id}/anomalies?hours=${hours}`,
      { method: "POST" }
    )
      .then(async (r) => {
        const text = await r.text()
        let d
        try {
          d = JSON.parse(text)
        } catch {
          // Server returned non-JSON (plain-text 500, nginx error page, etc.)
          throw new Error(`Service error (HTTP ${r.status}): ${text.slice(0, 120)}`)
        }
        if (!r.ok) {
          throw new Error(d.detail || d.error || `HTTP ${r.status}`)
        }
        return d
      })
      .then(d => {
        setData(d)
        setExpanded(null)
      })
      .catch(e => setError(e.message))
      .finally(() => setLoading(false))
  }, [farm?.id, hours, authFetch])

  useEffect(() => { load() }, [load])

  const severityColor = SEVERITY_COLOR[data?.severity] ?? "var(--text2)"
  const severityBg    = SEVERITY_BG[data?.severity]    ?? "transparent"

  return (
    <div className="ml-card">
      <div className="ml-card-header">
        <span className="ml-card-title">🔍 Anomaly Detection</span>
        <div style={{ display: "flex", gap: 6, alignItems: "center" }}>
          <select
            className="ml-select"
            value={hours}
            onChange={e => setHours(Number(e.target.value))}
          >
            <option value={1}>1h</option>
            <option value={6}>6h</option>
            <option value={24}>24h</option>
            <option value={48}>48h</option>
            <option value={168}>7d</option>
          </select>
          <button className="ml-refresh-btn" onClick={load} disabled={loading}>
            {loading ? "…" : "↻"}
          </button>
        </div>
      </div>

      {loading && !data && (
        <div className="ml-loading">Running Isolation Forest…</div>
      )}

      {error && (
        <div className="ml-error">⚠ {error}</div>
      )}

      {data && (
        <div className="anomaly-body">
          {/* Summary bar */}
          <div className="anomaly-summary" style={{ background: severityBg }}>
            <div className="anomaly-severity" style={{ color: severityColor }}>
              <span className="anomaly-severity-dot"
                style={{ background: severityColor }} />
              {data.severity.toUpperCase()}
            </div>
            <div className="anomaly-counts">
              <span className="anomaly-count-main">
                {data.anomaly_count}
                <span className="anomaly-count-sub"> anomalies</span>
              </span>
              <span className="anomaly-count-sep">/</span>
              <span className="anomaly-count-total">
                {data.total_readings} readings
              </span>
            </div>
            <div className="anomaly-rate">
              <span className="anomaly-rate-val"
                style={{ color: severityColor }}>
                {(data.anomaly_rate * 100).toFixed(1)}%
              </span>
              <span className="anomaly-rate-label">rate</span>
            </div>
          </div>

          {/* Anomaly list */}
          {data.anomaly_count === 0 ? (
            <div className="anomaly-empty">
              ✅ No anomalies detected in the last {hours}h
            </div>
          ) : (
            <div className="anomaly-list">
              {data.anomalies.slice(0, 10).map((a, i) => (
                <div key={i} className="anomaly-row"
                  onClick={() => setExpanded(expanded === i ? null : i)}>
                  <div className="anomaly-row-top">
                    <div className="anomaly-row-left">
                      <span className="anomaly-time">
                        {new Date(a.time).toLocaleTimeString("en-IN", {
                          hour: "2-digit", minute: "2-digit", second: "2-digit"
                        })}
                      </span>
                      {a.simulator_flag && (
                        <span className="anomaly-sim-badge">SIM</span>
                      )}
                    </div>
                    <div className="anomaly-readings">
                      {a.soil_moisture != null && (
                        <span>💧{a.soil_moisture.toFixed(1)}%</span>
                      )}
                      {a.temperature != null && (
                        <span>🌡{a.temperature.toFixed(1)}°C</span>
                      )}
                      {a.soil_ph != null && (
                        <span>⚗️pH {a.soil_ph.toFixed(2)}</span>
                      )}
                    </div>
                    <span className="anomaly-score">
                      score {a.anomaly_score.toFixed(3)}
                    </span>
                    <span className="anomaly-expand">
                      {expanded === i ? "▲" : "▼"}
                    </span>
                  </div>

                  {expanded === i && (
                    <div className="anomaly-reasons">
                      {a.reasons.map((r, j) => (
                        <div key={j} className="anomaly-reason">
                          <span className="anomaly-reason-dot" />
                          {r}
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              ))}
              {data.anomaly_count > 10 && (
                <div className="anomaly-more">
                  +{data.anomaly_count - 10} more anomalies
                </div>
              )}
            </div>
          )}
        </div>
      )}
    </div>
  )
}

import { useState, useEffect, useCallback } from "react"
import useAuthStore from "../store/useAuthStore"

export default function YieldForecast({ farm }) {
  const { authFetch } = useAuthStore()
  const [data, setData]       = useState(null)
  const [loading, setLoading] = useState(false)
  const [error, setError]     = useState(null)

  const load = useCallback(() => {
    if (!farm?.id) return
    setLoading(true)
    setError(null)
    authFetch(`http://localhost:8080/api/v1/farms/${farm.id}/yield-forecast`, {
      method: "POST",
    })
      .then(async (r) => {
        const text = await r.text()
        let d
        try { d = JSON.parse(text) } catch {
          throw new Error(`Service error (HTTP ${r.status}): ${text.slice(0, 120)}`)
        }
        if (!r.ok) throw new Error(d.detail || d.error || `HTTP ${r.status}`)
        return d
      })
      .then(d => setData(d))
      .catch(e => setError(e.message))
      .finally(() => setLoading(false))
  }, [farm?.id, authFetch])

  useEffect(() => { load() }, [load])

  const yieldPct = data ? Math.round(data.yield_index * 100) : null
  const barColor = yieldPct >= 90 ? "var(--green)"
                 : yieldPct >= 60 ? "var(--yellow)"
                 : "var(--red)"

  return (
    <div className="ml-card">
      <div className="ml-card-header">
        <span className="ml-card-title">🌾 Yield Forecast</span>
        <button className="ml-refresh-btn" onClick={load} disabled={loading}>
          {loading ? "…" : "↻"}
        </button>
      </div>

      {loading && !data && (
        <div className="ml-loading">Running XGBoost model…</div>
      )}

      {error && (
        <div className="ml-error">⚠ {error}</div>
      )}

      {data && (
        <div className="yield-body">
          {/* Main prediction */}
          <div className="yield-main">
            <div className="yield-number">
              <span className="yield-value">{data.predicted_yield.toFixed(2)}</span>
              <span className="yield-unit">t/ha</span>
            </div>
            <div className="yield-meta-col">
              <span className="yield-crop">{data.crop} · {data.region}</span>
              <span className="yield-horizon">{data.forecast_horizon}</span>
              <span className={`yield-confidence conf-${data.confidence}`}>
                {data.confidence} confidence
              </span>
            </div>
          </div>

          {/* Yield index bar */}
          <div className="yield-bar-section">
            <div className="yield-bar-labels">
              <span className="yield-bar-label">vs baseline ({data.baseline_yield} t/ha)</span>
              <span className="yield-bar-pct" style={{ color: barColor }}>
                {yieldPct}%
              </span>
            </div>
            <div className="yield-bar-track">
              <div
                className="yield-bar-fill"
                style={{
                  width: `${Math.min(yieldPct, 150)}%`,
                  background: barColor,
                }}
              />
              {/* 100% marker */}
              <div className="yield-bar-marker" style={{ left: "66.6%" }} />
            </div>
          </div>

          {/* Stats row */}
          <div className="yield-stats">
            <div className="yield-stat">
              <span className="yield-stat-label">Data Points</span>
              <span className="yield-stat-value">{data.data_points.toLocaleString()}</span>
            </div>
            <div className="yield-stat">
              <span className="yield-stat-label">Stress Score</span>
              <span className="yield-stat-value"
                style={{ color: data.stress_score > 0.5 ? "var(--red)" : data.stress_score > 0.25 ? "var(--yellow)" : "var(--green)" }}>
                {(data.stress_score * 100).toFixed(0)}%
              </span>
            </div>
            <div className="yield-stat">
              <span className="yield-stat-label">Yield Index</span>
              <span className="yield-stat-value">{data.yield_index.toFixed(3)}</span>
            </div>
          </div>
        </div>
      )}
    </div>
  )
}

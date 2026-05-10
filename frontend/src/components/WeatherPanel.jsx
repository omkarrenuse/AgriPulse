import { useState, useEffect, useCallback } from "react"
import useAuthStore from "../store/useAuthStore"

const CONDITION_MAP = {
  clear:  { icon: "☀️",  label: "Clear",      color: "var(--yellow)" },
  cloudy: { icon: "☁️",  label: "Cloudy",      color: "var(--text2)"  },
  rain:   { icon: "🌧️", label: "Rain",         color: "var(--blue)"   },
  storm:  { icon: "⛈️", label: "Storm",        color: "var(--red)"    },
  frost:  { icon: "🌨️", label: "Frost / Snow", color: "#a5f3fc"       },
}

function uvLabel(uv) {
  if (uv < 3)  return { label: "Low",       color: "var(--green)"  }
  if (uv < 6)  return { label: "Moderate",  color: "var(--yellow)" }
  if (uv < 8)  return { label: "High",      color: "var(--orange)" }
  if (uv < 11) return { label: "Very High", color: "var(--red)"    }
  return              { label: "Extreme",   color: "#f43f5e"       }
}

function fmt(val, decimals = 1) {
  return Number(val).toFixed(decimals)
}

function timeAgo(isoStr) {
  if (!isoStr) return ""
  const diff = Math.floor((Date.now() - new Date(isoStr)) / 60000)
  if (diff < 1)  return "just now"
  if (diff < 60) return `${diff}m ago`
  const h = Math.floor(diff / 60)
  if (h < 24)    return `${h}h ago`
  return `${Math.floor(h / 24)}d ago`
}

// Only renders if value is not null/undefined
function WeatherStat({ icon, value, label, children }) {
  if (value == null) return null
  return (
    <div className="weather-stat">
      <span className="weather-stat-icon">{icon}</span>
      <div className="weather-stat-body">
        <span className="weather-stat-val">{children ?? value}</span>
        <span className="weather-stat-label">{label}</span>
      </div>
    </div>
  )
}

export default function WeatherPanel({ farm }) {
  const { authFetch } = useAuthStore()
  const [data, setData]       = useState(null)
  const [loading, setLoading] = useState(false)
  const [error, setError]     = useState(null)

  const load = useCallback(() => {
    if (!farm?.id) return
    setLoading(true)
    setError(null)
    authFetch(`http://localhost:8080/api/v1/farms/${farm.id}/weather`)
      .then(async (r) => {
        const text = await r.text()
        try { return JSON.parse(text) }
        catch { throw new Error(`Service error (HTTP ${r.status})`) }
      })
      .then(d => setData(d))
      .catch(e => setError(e.message))
      .finally(() => setLoading(false))
  }, [farm?.id, authFetch])

  useEffect(() => {
    load()
    const interval = setInterval(load, 5 * 60 * 1000)
    return () => clearInterval(interval)
  }, [load])

  const cond = CONDITION_MAP[data?.condition] ?? {
    icon: "🌡", label: data?.condition ?? "—", color: "var(--text2)"
  }

  return (
    <div className="weather-panel">
      <div className="weather-header">
        <span className="weather-title">🌤 Weather</span>
        <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
          {data?.time && (
            <span className="weather-updated">Updated {timeAgo(data.time)}</span>
          )}
          <button className="ml-refresh-btn" onClick={load} disabled={loading}>
            {loading ? "…" : "↻"}
          </button>
        </div>
      </div>

      {error && <div className="ml-error">⚠ {error}</div>}

      {!data?.available && !loading && !error && (
        <div className="weather-unavailable">
          No weather data yet — trigger the <code>weather_hourly</code> DAG in Airflow
        </div>
      )}

      {data?.available && (
        <div className="weather-body">

          {/* Condition + description */}
          <div className="weather-condition">
            <span className="weather-icon">{cond.icon}</span>
            <div>
              <div className="weather-label" style={{ color: cond.color }}>
                {cond.label}
              </div>
              {data.description && (
                <div className="weather-desc">{data.description}</div>
              )}
            </div>
          </div>

          {/* Stats — only rendered when the value is non-null */}
          <div className="weather-stats">
            <WeatherStat icon="🌡" value={data.feels_like} label="Feels like">
              {fmt(data.feels_like)}°C
            </WeatherStat>

            <WeatherStat icon="💧" value={data.humidity_pct} label="Humidity">
              {fmt(data.humidity_pct, 0)}%
            </WeatherStat>

            <WeatherStat icon="💨" value={data.wind_kmh} label="Wind">
              {fmt(data.wind_kmh)} km/h
            </WeatherStat>

            <WeatherStat icon="🌧" value={data.rainfall_mm} label="Rainfall (1h)">
              {fmt(data.rainfall_mm)} mm
            </WeatherStat>

            {/* UV — only show if > 0 (0 means not fetched) */}
            {data.uv_index > 0 && (() => {
              const uv = uvLabel(data.uv_index)
              return (
                <div className="weather-stat">
                  <span className="weather-stat-icon">🔆</span>
                  <div className="weather-stat-body">
                    <span className="weather-stat-val" style={{ color: uv.color }}>
                      {fmt(data.uv_index, 0)}
                      <span style={{ fontSize: "0.6rem", marginLeft: 4 }}>{uv.label}</span>
                    </span>
                    <span className="weather-stat-label">UV index</span>
                  </div>
                </div>
              )
            })()}

            <WeatherStat icon="🌫" value={data.visibility_km} label="Visibility">
              {fmt(data.visibility_km)} km
            </WeatherStat>
          </div>

          {/* Secondary row — pressure + cloud cover, only if available */}
          {(data.pressure_hpa != null || data.cloud_pct != null) && (
            <div className="weather-secondary">
              {data.pressure_hpa != null && (
                <span className="weather-secondary-item">
                  🔵 {fmt(data.pressure_hpa, 0)} hPa
                  <span className="weather-secondary-label"> pressure</span>
                </span>
              )}
              {data.cloud_pct != null && (
                <span className="weather-secondary-item">
                  ☁ {fmt(data.cloud_pct, 0)}%
                  <span className="weather-secondary-label"> cloud cover</span>
                </span>
              )}
            </div>
          )}

          {/* Advisories */}
          {(data.condition === "storm" || data.rainfall_mm > 20) && (
            <div className="weather-advisory">
              {data.condition === "storm"
                ? "⛈ Storm conditions — check field drainage"
                : "🌧 Heavy rainfall — monitor soil moisture"}
            </div>
          )}
          {data.uv_index >= 8 && (
            <div className="weather-advisory" style={{
              color: "var(--orange)", background: "rgba(249,115,22,0.08)",
              borderLeftColor: "var(--orange)"
            }}>
              🔆 Very high UV — protect crops and workers
            </div>
          )}
        </div>
      )}
    </div>
  )
}

import { useState, useEffect, useCallback } from "react"
import {
  ComposedChart, Line, Area, XAxis, YAxis, Tooltip,
  ResponsiveContainer, CartesianGrid, ReferenceLine,
} from "recharts"
import useAuthStore from "../store/useAuthStore"

const COMMODITIES = ["wheat", "rice", "maize", "cotton", "soybean", "onion", "tomato"]

const TREND_COLOR = {
  rising:  "var(--green)",
  falling: "var(--red)",
  stable:  "var(--blue)",
}

const TREND_ICON = { rising: "↑", falling: "↓", stable: "→" }

export default function PriceForecast({ farm }) {
  const { authFetch } = useAuthStore()
  const [commodity, setCommodity] = useState(
    farm?.crop?.toLowerCase() || "wheat"
  )
  const [data, setData]       = useState(null)
  const [loading, setLoading] = useState(false)
  const [error, setError]     = useState(null)

  const load = useCallback((c) => {
    setLoading(true)
    setError(null)
    authFetch("http://localhost:8080/api/v1/ml/price-forecast", {
      method: "POST",
      body: JSON.stringify({ commodity: c, days: 7 }),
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
  }, [authFetch])

  useEffect(() => { load(commodity) }, [commodity, load])

  // Sync commodity when farm changes
  useEffect(() => {
    if (farm?.crop) {
      const c = farm.crop.toLowerCase()
      if (COMMODITIES.includes(c)) setCommodity(c)
    }
  }, [farm?.crop])

  const chartData = data?.forecast?.map(f => ({
    date:  f.date.slice(5),   // "MM-DD"
    price: f.price_inr,
    lower: f.lower_bound,
    upper: f.upper_bound,
    band:  [f.lower_bound, f.upper_bound],
  })) ?? []

  const trendColor = TREND_COLOR[data?.trend] ?? "var(--text2)"

  return (
    <div className="ml-card">
      <div className="ml-card-header">
        <span className="ml-card-title">📈 Market Price Forecast</span>
        <div style={{ display: "flex", gap: 6, alignItems: "center" }}>
          <select
            className="ml-select"
            value={commodity}
            onChange={e => setCommodity(e.target.value)}
          >
            {COMMODITIES.map(c => (
              <option key={c} value={c}>{c.charAt(0).toUpperCase() + c.slice(1)}</option>
            ))}
          </select>
          <button className="ml-refresh-btn" onClick={() => load(commodity)} disabled={loading}>
            {loading ? "…" : "↻"}
          </button>
        </div>
      </div>

      {loading && !data && (
        <div className="ml-loading">Running AutoARIMA model…</div>
      )}

      {error && (
        <div className="ml-error">⚠ {error}</div>
      )}

      {data && (
        <div className="price-body">
          {/* Summary row */}
          <div className="price-summary">
            <div className="price-current">
              <span className="price-value">
                ₹{data.forecast[0]?.price_inr.toFixed(0)}
              </span>
              <span className="price-unit">/quintal</span>
            </div>
            <div className="price-trend" style={{ color: trendColor }}>
              <span className="price-trend-icon">{TREND_ICON[data.trend]}</span>
              <span className="price-trend-label">{data.trend}</span>
              <span className="price-trend-pct">
                {data.trend_pct > 0 ? "+" : ""}{data.trend_pct.toFixed(1)}%
              </span>
            </div>
            <div className="price-source">
              <span className="price-source-label">
                {data.data_source === "historical" ? "📊 Live data" : "🔮 Simulated"}
              </span>
              <span className="price-source-days">{data.history_days}d history</span>
            </div>
          </div>

          {/* Chart */}
          <ResponsiveContainer width="100%" height={150}>
            <ComposedChart data={chartData} margin={{ top: 4, right: 4, left: -10, bottom: 0 }}>
              <defs>
                <linearGradient id="priceGrad" x1="0" y1="0" x2="0" y2="1">
                  <stop offset="5%"  stopColor="#60a5fa" stopOpacity={0.25} />
                  <stop offset="95%" stopColor="#60a5fa" stopOpacity={0.02} />
                </linearGradient>
              </defs>
              <CartesianGrid strokeDasharray="3 3" stroke="rgba(255,255,255,0.04)" />
              <XAxis dataKey="date" tick={{ fontSize: 9, fill: "#6b7280" }}
                tickLine={false} axisLine={false} />
              <YAxis tick={{ fontSize: 9, fill: "#6b7280" }}
                tickLine={false} axisLine={false} width={45}
                tickFormatter={v => `₹${v.toFixed(0)}`} />
              <Tooltip
                contentStyle={{
                  background: "#111827", border: "1px solid #1f2937",
                  borderRadius: 8, fontSize: 11, color: "#f9fafb",
                }}
                formatter={(v, name) => {
                  if (name === "price") return [`₹${v.toFixed(2)}`, "Forecast"]
                  return null
                }}
                labelStyle={{ color: "#9ca3af" }}
              />
              {/* Confidence band */}
              <Area dataKey="upper" stroke="none" fill="url(#priceGrad)"
                isAnimationActive={false} legendType="none" />
              <Area dataKey="lower" stroke="none" fill="var(--bg3)"
                isAnimationActive={false} legendType="none" />
              {/* Price line */}
              <Line dataKey="price" stroke="#60a5fa" strokeWidth={2}
                dot={{ r: 3, fill: "#60a5fa", strokeWidth: 0 }}
                activeDot={{ r: 5, strokeWidth: 0 }}
                isAnimationActive={false} />
            </ComposedChart>
          </ResponsiveContainer>

          {/* 7-day table */}
          <div className="price-table">
            {data.forecast.map((f, i) => (
              <div key={i} className="price-row">
                <span className="price-row-date">{f.date.slice(5)}</span>
                <span className="price-row-val">₹{f.price_inr.toFixed(0)}</span>
                <span className="price-row-range">
                  {f.lower_bound.toFixed(0)}–{f.upper_bound.toFixed(0)}
                </span>
              </div>
            ))}
          </div>
        </div>
      )}
    </div>
  )
}

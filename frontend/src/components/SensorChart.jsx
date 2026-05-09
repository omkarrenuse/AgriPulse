import { useMemo } from "react"
import { useFarmStore } from "../store/useFarmStore"
import {
  AreaChart, Area, XAxis, YAxis, Tooltip,
  ResponsiveContainer, CartesianGrid, ReferenceLine,
} from "recharts"

// Show a tick every N points so the axis doesn't crowd
const TICK_EVERY = 10

export default function SensorChart({ farmId, metric, label, color }) {
  const allReadings = useFarmStore((s) => s.readings[farmId])
  const readings    = useMemo(() => allReadings ?? [], [allReadings])

  const data = useMemo(() =>
    readings.map((r) => ({
      // Keep raw ms timestamp for correct spacing
      ts:    new Date(r.timestamp).getTime(),
      // Human-readable label for tooltip and axis
      label: new Date(r.timestamp).toLocaleTimeString("en-IN", {
        hour:   "2-digit",
        minute: "2-digit",
        second: "2-digit",
        hour12: false,
      }),
      value: r[metric],
    })),
    [readings, metric]
  )

  const latest    = data[data.length - 1]?.value
  const oldest    = data[0]?.label
  const newest    = data[data.length - 1]?.label
  const spanLabel = data.length > 1 ? `${oldest} → ${newest}` : null

  // Pick evenly-spaced tick indices so axis doesn't crowd
  const tickIndices = useMemo(() => {
    if (data.length === 0) return []
    const indices = []
    for (let i = 0; i < data.length; i += TICK_EVERY) indices.push(i)
    // Always include the last point
    if (indices[indices.length - 1] !== data.length - 1) {
      indices.push(data.length - 1)
    }
    return indices
  }, [data.length])

  const ticks = tickIndices.map(i => data[i]?.ts).filter(Boolean)

  return (
    <div className="chart-card">
      <div className="chart-header">
        <span className="chart-label">{label}</span>
        <div style={{ display: "flex", alignItems: "baseline", gap: 8 }}>
          {spanLabel && (
            <span className="chart-timespan">{spanLabel}</span>
          )}
          {latest != null && (
            <span className="chart-latest" style={{ color }}>
              {latest.toFixed(2)}
            </span>
          )}
        </div>
      </div>

      {data.length === 0 ? (
        <div className="chart-empty">Waiting for data…</div>
      ) : (
        <ResponsiveContainer width="100%" height={140}>
          <AreaChart data={data} margin={{ top: 4, right: 8, left: 8, bottom: 0 }}>
            <defs>
              <linearGradient id={`grad-${metric}`} x1="0" y1="0" x2="0" y2="1">
                <stop offset="5%"  stopColor={color} stopOpacity={0.3} />
                <stop offset="95%" stopColor={color} stopOpacity={0.02} />
              </linearGradient>
            </defs>

            <CartesianGrid strokeDasharray="3 3" stroke="rgba(255,255,255,0.05)" />

            {/* X axis uses raw ms timestamp for correct time spacing */}
            <XAxis
              dataKey="ts"
              type="number"
              scale="time"
              domain={["dataMin", "dataMax"]}
              ticks={ticks}
              tickFormatter={(ts) =>
                new Date(ts).toLocaleTimeString("en-IN", {
                  hour:   "2-digit",
                  minute: "2-digit",
                  second: "2-digit",
                  hour12: false,
                })
              }
              tick={{ fontSize: 9, fill: "#6b7280" }}
              tickLine={false}
              axisLine={false}
            />

            <YAxis
              tick={{ fontSize: 9, fill: "#6b7280" }}
              tickLine={false}
              axisLine={false}
              width={42}
              tickFormatter={(v) => v?.toFixed(1)}
            />

            <Tooltip
              contentStyle={{
                background: "#111827",
                border: "1px solid #1f2937",
                borderRadius: 8,
                fontSize: 12,
                color: "#f9fafb",
              }}
              labelFormatter={(ts) =>
                new Date(ts).toLocaleTimeString("en-IN", {
                  hour:   "2-digit",
                  minute: "2-digit",
                  second: "2-digit",
                  hour12: false,
                })
              }
              formatter={(v) => [v?.toFixed(2), label]}
              labelStyle={{ color: "#9ca3af" }}
            />

            <Area
              type="monotone"
              dataKey="value"
              stroke={color}
              strokeWidth={2}
              fill={`url(#grad-${metric})`}
              dot={false}
              activeDot={{ r: 4, strokeWidth: 0 }}
              isAnimationActive={false}
            />
          </AreaChart>
        </ResponsiveContainer>
      )}

      {/* Reading count badge */}
      <div className="chart-footer">
        <span className="chart-count">{data.length} readings</span>
        {data.length >= 60 && (
          <span className="chart-window">last 60 pts</span>
        )}
      </div>
    </div>
  )
}

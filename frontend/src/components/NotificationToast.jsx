import { useEffect, useRef, useState } from "react"
import { useFarmStore } from "../store/useFarmStore"

const MAX_TOASTS = 5
const TOAST_DURATION = 6000  // ms before auto-dismiss

export default function NotificationToast() {
  const [toasts, setToasts] = useState([])
  const alerts     = useFarmStore((s) => s.alerts)
  const seenRef    = useRef(new Set())   // tracks alert timestamps already shown
  const idRef      = useRef(0)

  useEffect(() => {
    if (alerts.length === 0) return

    // Only process the most recent alert — check if we've seen it already
    const latest = alerts[0]
    // Use Timestamp + FarmID + Rule as a unique key
    const key = `${latest.Timestamp}-${latest.FarmID}-${latest.Rule}`
    if (seenRef.current.has(key)) return
    seenRef.current.add(key)

    // Keep seen set from growing unbounded
    if (seenRef.current.size > 200) {
      const arr = [...seenRef.current]
      seenRef.current = new Set(arr.slice(-100))
    }

    const id = ++idRef.current
    setToasts(prev => [
      { id, alert: latest, exiting: false },
      ...prev,
    ].slice(0, MAX_TOASTS))

    setTimeout(() => dismiss(id), TOAST_DURATION)
  }, [alerts])

  const dismiss = (id) => {
    setToasts(prev => prev.map(t => t.id === id ? { ...t, exiting: true } : t))
    setTimeout(() => setToasts(prev => prev.filter(t => t.id !== id)), 300)
  }

  if (toasts.length === 0) return null

  return (
    <div className="toast-container">
      {toasts.map(({ id, alert, exiting }) => (
        <div
          key={id}
          className={`toast toast-${alert.Level?.toLowerCase()} ${exiting ? "toast-exit" : "toast-enter"}`}
        >
          <div className="toast-icon">
            {alert.Level === "CRITICAL" ? "🚨" : "⚠️"}
          </div>
          <div className="toast-body">
            <div className="toast-title">
              <span className={`toast-level level-${alert.Level?.toLowerCase()}`}>
                {alert.Level}
              </span>
              {/* Prefer human-readable farm name over raw ID */}
              <span className="toast-farm">{alert.FarmName || alert.FarmID}</span>
            </div>
            <div className="toast-message">
              {alert.Rule?.replace(/_/g, " ")} — {alert.Value?.toFixed(2)}
              {alert.Threshold ? ` (threshold: ${alert.Threshold.toFixed(2)})` : ""}
            </div>
          </div>
          <button className="toast-close" onClick={() => dismiss(id)}>✕</button>
          <div className="toast-progress" style={{ animationDuration: `${TOAST_DURATION}ms` }} />
        </div>
      ))}
    </div>
  )
}

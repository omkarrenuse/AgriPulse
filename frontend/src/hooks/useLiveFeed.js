import { useEffect, useRef, useCallback } from "react"
import { useFarmStore } from "../store/useFarmStore"
import useAuthStore from "../store/useAuthStore"

export function useLiveFeed() {
  const wsRef          = useRef(null)
  const reconnectTimer = useRef(null)
  const { addReading, addAlert, setConnected } = useFarmStore()
  const token = useAuthStore((s) => s.token)

  const connect = useCallback(() => {
    if (!token) return
    if (wsRef.current?.readyState === WebSocket.OPEN) return

    // Pass JWT as query param — browsers can't set headers on WS upgrades
    const url = `ws://localhost:8080/ws?token=${encodeURIComponent(token)}`
    const ws  = new WebSocket(url)
    wsRef.current = ws

    ws.onopen = () => {
      setConnected(true)
      if (reconnectTimer.current) clearTimeout(reconnectTimer.current)
    }

    ws.onmessage = (e) => {
      try {
        const msg = JSON.parse(e.data)
        if (msg.type === "sensor_reading") addReading(msg.payload)
        if (msg.type === "alert")          addAlert(msg.payload)
      } catch (_) {}
    }

    ws.onclose = () => {
      setConnected(false)
      reconnectTimer.current = setTimeout(connect, 3000)
    }

    ws.onerror = () => ws.close()
  }, [token, addReading, addAlert, setConnected])

  useEffect(() => {
    connect()
    return () => {
      wsRef.current?.close()
      if (reconnectTimer.current) clearTimeout(reconnectTimer.current)
    }
  }, [connect])
}

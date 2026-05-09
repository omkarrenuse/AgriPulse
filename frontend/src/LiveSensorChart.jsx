// AgriPulse — React live sensor feed
// useLiveFarm: WebSocket hook that connects to the Go hub
// and streams real-time sensor readings + alerts.
//
// npm install zustand recharts

import { useEffect, useRef, useCallback } from "react";
import { create } from "zustand";
import {
  LineChart, Line, XAxis, YAxis, Tooltip,
  ResponsiveContainer, CartesianGrid, Legend,
} from "recharts";

// ── Global store (Zustand) ────────────────────────────────────────────────────
// Zustand lets any component subscribe to any slice without prop drilling.

const MAX_HISTORY = 60; // keep last 60 readings per farm on the client

const useFarmStore = create((set) => ({
  readings:  {},   // { [farmId]: SensorReading[] }
  alerts:    [],   // Alert[]
  connected: false,

  addReading: (r) =>
    set((state) => {
      const prev = state.readings[r.farm_id] ?? [];
      return {
        readings: {
          ...state.readings,
          [r.farm_id]: [...prev, r].slice(-MAX_HISTORY),
        },
      };
    }),

  addAlert: (alert) =>
    set((state) => ({
      alerts: [alert, ...state.alerts].slice(0, 100),
    })),

  setConnected: (connected) => set({ connected }),
}));

// ── WebSocket hook ────────────────────────────────────────────────────────────

/**
 * useLiveFarm(farmId?)
 * Connects to the Go WebSocket hub and pipes messages into Zustand.
 * farmId is optional — omit to receive all farms.
 */
export function useLiveFarm(farmId = "") {
  const wsRef = useRef(null);
  const { addReading, addAlert, setConnected } = useFarmStore();

  const connect = useCallback(() => {
    const url = farmId
      ? `ws://localhost:8080/ws?farm_id=${farmId}`
      : `ws://localhost:8080/ws`;

    const ws = new WebSocket(url);
    wsRef.current = ws;

    ws.onopen = () => {
      setConnected(true);
      console.log("[WS] connected");
    };

    ws.onmessage = (event) => {
      try {
        const msg = JSON.parse(event.data);
        if (msg.type === "sensor_reading") addReading(msg.payload);
        if (msg.type === "alert")          addAlert(msg.payload);
      } catch (e) {
        console.warn("[WS] parse error:", e);
      }
    };

    ws.onclose = () => {
      setConnected(false);
      console.log("[WS] disconnected — reconnecting in 3s");
      setTimeout(connect, 3000); // auto-reconnect
    };

    ws.onerror = (err) => {
      console.error("[WS] error:", err);
      ws.close();
    };
  }, [farmId, addReading, addAlert, setConnected]);

  useEffect(() => {
    connect();
    return () => {
      wsRef.current?.close();
    };
  }, [connect]);
}

// ── Live sensor chart component ───────────────────────────────────────────────

const ALERT_COLORS = { WARNING: "#F59E0B", CRITICAL: "#EF4444" };

export function LiveSensorChart({ farmId }) {
  useLiveFarm(farmId);

  const allReadings = useFarmStore((s) => s.readings[farmId]);
  const readings = allReadings ?? [];
  const allAlerts = useFarmStore((s) => s.alerts);
  const alerts = allAlerts.filter((a) => a.farm_id === farmId);
  const connected = useFarmStore((s) => s.connected);

  // Format for Recharts
  const chartData = readings.map((r) => ({
    time:     new Date(r.timestamp).toLocaleTimeString(),
    moisture: r.soil_moisture,
    temp:     r.temperature,
    humidity: r.humidity,
    ph:       r.soil_ph,
  }));

  const latest = readings[readings.length - 1];

  return (
    <div style={{ padding: "1rem 0" }}>
      {/* Status bar */}
      <div style={{
        display: "flex", gap: "1rem", alignItems: "center",
        marginBottom: "1rem", flexWrap: "wrap",
      }}>
        <StatusDot connected={connected} />
        <span style={{ color: "var(--color-text-secondary)", fontSize: 13 }}>
          {farmId} — {readings.length} readings buffered
        </span>
        {latest && (
          <>
            <Stat label="Moisture" value={`${latest.soil_moisture}%`}
              warn={latest.soil_moisture < 35} critical={latest.soil_moisture < 20} />
            <Stat label="Temp"     value={`${latest.temperature}°C`}
              warn={latest.temperature > 38} />
            <Stat label="pH"       value={latest.soil_ph}
              warn={latest.soil_ph < 5.5 || latest.soil_ph > 8.0} />
            <Stat label="Humidity" value={`${latest.humidity}%`} />
          </>
        )}
      </div>

      {/* Main chart */}
      <ResponsiveContainer width="100%" height={220}>
        <LineChart data={chartData}>
          <CartesianGrid strokeDasharray="3 3" stroke="var(--color-border-tertiary)" />
          <XAxis dataKey="time" tick={{ fontSize: 11, fill: "var(--color-text-tertiary)" }}
            interval="preserveStartEnd" />
          <YAxis tick={{ fontSize: 11, fill: "var(--color-text-tertiary)" }} width={36} />
          <Tooltip contentStyle={{
            background: "var(--color-background-primary)",
            border: "1px solid var(--color-border-secondary)",
            borderRadius: 8, fontSize: 12,
          }} />
          <Legend wrapperStyle={{ fontSize: 12 }} />
          <Line type="monotone" dataKey="moisture" stroke="#1D9E75" dot={false}
            strokeWidth={2} name="Soil moisture %" />
          <Line type="monotone" dataKey="temp"     stroke="#D85A30" dot={false}
            strokeWidth={2} name="Temperature °C" />
          <Line type="monotone" dataKey="humidity" stroke="#378ADD" dot={false}
            strokeWidth={1.5} name="Humidity %" />
        </LineChart>
      </ResponsiveContainer>

      {/* Alert panel */}
      {alerts.length > 0 && (
        <div style={{ marginTop: "1rem" }}>
          <p style={{ fontSize: 12, color: "var(--color-text-secondary)", marginBottom: 6 }}>
            Recent alerts
          </p>
          <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
            {alerts.slice(0, 5).map((a, i) => (
              <AlertRow key={i} alert={a} />
            ))}
          </div>
        </div>
      )}
    </div>
  );
}

// ── Sub-components ────────────────────────────────────────────────────────────

function StatusDot({ connected }) {
  return (
    <span style={{
      display: "inline-block",
      width: 8, height: 8, borderRadius: "50%",
      background: connected ? "#1D9E75" : "#888780",
    }} />
  );
}

function Stat({ label, value, warn, critical }) {
  const color = critical ? "#EF4444" : warn ? "#F59E0B" : "var(--color-text-primary)";
  return (
    <span style={{ fontSize: 13 }}>
      <span style={{ color: "var(--color-text-tertiary)" }}>{label} </span>
      <span style={{ color, fontWeight: 500 }}>{value}</span>
    </span>
  );
}

function AlertRow({ alert }) {
  const color = ALERT_COLORS[alert.level] ?? "#888";
  return (
    <div style={{
      display: "flex", gap: 10, alignItems: "center",
      padding: "6px 10px",
      background: "var(--color-background-secondary)",
      borderRadius: 8,
      borderLeft: `3px solid ${color}`,
    }}>
      <span style={{ color, fontSize: 11, fontWeight: 500, minWidth: 60 }}>
        {alert.level}
      </span>
      <span style={{ fontSize: 12, color: "var(--color-text-primary)" }}>
        {alert.rule.replace(/_/g, " ")}
      </span>
      <span style={{ fontSize: 12, color: "var(--color-text-tertiary)", marginLeft: "auto" }}>
        {alert.value?.toFixed(1)} / {alert.threshold}
      </span>
    </div>
  );
}

// ── Demo usage ────────────────────────────────────────────────────────────────
// In App.jsx:
//
// import { LiveSensorChart } from "./LiveSensorChart";
//
// function App() {
//   return <LiveSensorChart farmId="FARM-001" />;
// }

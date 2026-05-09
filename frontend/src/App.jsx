import { useState, useEffect } from "react"
import useAuthStore from "./store/useAuthStore"
import LoginPage from "./components/LoginPage"
import Dashboard from "./components/Dashboard"
import "./index.css"

export default function App() {
  const { token, user, authFetch, logout } = useAuthStore()
  const [farms, setFarms]               = useState([])
  const [selectedFarm, setSelectedFarm] = useState(null)
  const [loadingFarms, setLoadingFarms] = useState(false)

  // Load farms once logged in
  useEffect(() => {
    if (!token) return
    setLoadingFarms(true)
    authFetch("http://localhost:8080/api/v1/farms")
      .then(r => r.json())
      .then(data => {
        const list = Array.isArray(data) ? data : []
        setFarms(list)
        if (list.length > 0) setSelectedFarm(list[0])
      })
      .catch(console.error)
      .finally(() => setLoadingFarms(false))
  }, [token])

  if (!token) return <LoginPage />

  if (loadingFarms) return (
    <div style={{ display:"flex", alignItems:"center", justifyContent:"center",
      height:"100vh", color:"var(--color-text-secondary)", fontSize:14 }}>
      Loading your farms…
    </div>
  )

  if (farms.length === 0) return (
    <div style={{ display:"flex", flexDirection:"column", alignItems:"center",
      justifyContent:"center", height:"100vh", gap:12 }}>
      <p style={{ color:"var(--color-text-secondary)", fontSize:14 }}>
        No farms assigned to your account yet.
      </p>
      <p style={{ color:"var(--color-text-tertiary)", fontSize:12 }}>
        Contact an admin to assign farms to your account.
      </p>
      <button onClick={logout} style={{ marginTop:8, padding:"8px 20px",
        borderRadius:8, border:"1px solid var(--color-border-secondary)",
        background:"none", color:"var(--color-text-secondary)", cursor:"pointer" }}>
        Sign out
      </button>
    </div>
  )

  return (
    <Dashboard
      farms={farms}
      selectedFarm={selectedFarm || farms[0]}
      onSelectFarm={setSelectedFarm}
      user={user}
      onLogout={logout}
    />
  )
}

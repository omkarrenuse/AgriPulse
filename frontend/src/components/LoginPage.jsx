import { useState } from "react"
import useAuthStore from "../store/useAuthStore"

export default function LoginPage() {
  const [mode, setMode]         = useState("login")  // "login" | "register"
  const [email, setEmail]       = useState("")
  const [name, setName]         = useState("")
  const [password, setPassword] = useState("")
  const { login, register, loading, error } = useAuthStore()

  const submit = async (e) => {
    e.preventDefault()
    if (mode === "login") {
      await login(email, password)
    } else {
      await register(email, name, password)
    }
  }

  return (
    <div className="login-shell">
      <div className="login-card">
        <div className="login-logo">🌱 AgriPulse</div>
        <p className="login-sub">Smart farm intelligence platform</p>

        <div className="login-tabs">
          <button className={mode === "login" ? "active" : ""} onClick={() => setMode("login")}>
            Sign in
          </button>
          <button className={mode === "register" ? "active" : ""} onClick={() => setMode("register")}>
            Register
          </button>
        </div>

        <form onSubmit={submit} className="login-form">
          {mode === "register" && (
            <div className="field">
              <label>Full name</label>
              <input type="text" value={name} onChange={e => setName(e.target.value)}
                placeholder="Ravi Sharma" required />
            </div>
          )}
          <div className="field">
            <label>Email</label>
            <input type="email" value={email} onChange={e => setEmail(e.target.value)}
              placeholder="ravi@sharma.farm" required />
          </div>
          <div className="field">
            <label>Password</label>
            <input type="password" value={password} onChange={e => setPassword(e.target.value)}
              placeholder="min 8 characters" required minLength={8} />
          </div>

          {error && <p className="login-error">{error}</p>}

          <button type="submit" className="login-btn" disabled={loading}>
            {loading ? "Please wait…" : mode === "login" ? "Sign in" : "Create account"}
          </button>
        </form>

        <p className="login-hint">
          {mode === "login"
            ? "New farmer? Register to monitor your fields."
            : "Already have an account? Sign in above."}
        </p>
      </div>
    </div>
  )
}

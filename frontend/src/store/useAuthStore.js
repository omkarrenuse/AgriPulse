import { create } from "zustand"

// Persist token to sessionStorage so page reloads don't log the user out.
// sessionStorage is cleared when the tab is closed — safer than localStorage.
const stored = (() => {
  try {
    const t = sessionStorage.getItem("agripulse_token")
    const u = sessionStorage.getItem("agripulse_user")
    return { token: t || null, user: u ? JSON.parse(u) : null }
  } catch { return { token: null, user: null } }
})()

const useAuthStore = create((set, get) => ({
  token:   stored.token,
  user:    stored.user,
  loading: false,
  error:   null,

  login: async (email, password) => {
    set({ loading: true, error: null })
    try {
      const res = await fetch("http://localhost:8080/api/v1/auth/login", {
        method:  "POST",
        headers: { "Content-Type": "application/json" },
        body:    JSON.stringify({ email, password }),
      })
      const data = await res.json()
      if (!res.ok) throw new Error(data.error || "Login failed")
      sessionStorage.setItem("agripulse_token", data.token)
      sessionStorage.setItem("agripulse_user",  JSON.stringify(data.user))
      set({ token: data.token, user: data.user, loading: false })
      return true
    } catch (err) {
      set({ error: err.message, loading: false })
      return false
    }
  },

  register: async (email, name, password) => {
    set({ loading: true, error: null })
    try {
      const res = await fetch("http://localhost:8080/api/v1/auth/register", {
        method:  "POST",
        headers: { "Content-Type": "application/json" },
        body:    JSON.stringify({ email, name, password, role: "farmer" }),
      })
      const data = await res.json()
      if (!res.ok) throw new Error(data.error || "Registration failed")
      return get().login(email, password)
    } catch (err) {
      set({ error: err.message, loading: false })
      return false
    }
  },

  logout: () => {
    sessionStorage.removeItem("agripulse_token")
    sessionStorage.removeItem("agripulse_user")
    set({ token: null, user: null, error: null })
  },

  // Authenticated fetch helper — attaches Bearer token automatically
  authFetch: async (url, options = {}) => {
    const token = get().token
    return fetch(url, {
      ...options,
      headers: {
        "Content-Type": "application/json",
        ...(token ? { Authorization: `Bearer ${token}` } : {}),
        ...options.headers,
      },
    })
  },
}))

export default useAuthStore

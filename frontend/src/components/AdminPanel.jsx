import { useState, useEffect, useCallback } from "react"
import useAuthStore from "../store/useAuthStore"

const CROPS   = ["Wheat", "Rice", "Cotton", "Sugarcane", "Maize"]
const REGIONS = ["Punjab", "Maharashtra", "Andhra Pradesh", "Rajasthan", "UP", "Bihar", "Gujarat"]

const EMPTY_FARM = { id: "", name: "", crop: "Wheat", region: "Punjab", area_ha: 10, owner_id: "" }

export default function AdminPanel({ onClose }) {
  const { authFetch } = useAuthStore()

  const [tab, setTab]       = useState("farms")   // "farms" | "users"
  const [farms, setFarms]   = useState([])
  const [users, setUsers]   = useState([])
  const [loading, setLoading] = useState(false)
  const [msg, setMsg]       = useState(null)       // { type: "ok"|"err", text }

  // Farm form state
  const [editFarm, setEditFarm]   = useState(null)   // null = closed, {} = new, {id,...} = edit
  const [farmForm, setFarmForm]   = useState(EMPTY_FARM)

  // User assign state
  const [assignUser, setAssignUser]     = useState(null)
  const [assignedFarms, setAssignedFarms] = useState([])

  const flash = (type, text) => {
    setMsg({ type, text })
    setTimeout(() => setMsg(null), 3500)
  }

  const loadFarms = useCallback(() => {
    authFetch("http://localhost:8080/api/v1/farms")
      .then(r => r.json()).then(d => setFarms(Array.isArray(d) ? d : []))
  }, [authFetch])

  const loadUsers = useCallback(() => {
    authFetch("http://localhost:8080/api/v1/admin/users")
      .then(r => r.json()).then(d => setUsers(Array.isArray(d) ? d : []))
  }, [authFetch])

  useEffect(() => { loadFarms(); loadUsers() }, [loadFarms, loadUsers])

  // ── Farm CRUD ──────────────────────────────────────────────────────────────
  const openNewFarm = () => {
    // Auto-generate next farm ID based on existing farms
    const existingNums = farms
      .map(f => parseInt(f.id.replace("FARM-", "")))
      .filter(n => !isNaN(n))
    const nextNum = existingNums.length > 0 ? Math.max(...existingNums) + 1 : 1
    const nextID  = `FARM-${String(nextNum).padStart(3, "0")}`
    setFarmForm({ ...EMPTY_FARM, id: nextID })
    setEditFarm("new")
  }

  const openEditFarm = (farm) => {
    setFarmForm({
      id:       farm.id,
      name:     farm.name,
      crop:     farm.crop,
      region:   farm.region,
      area_ha:  farm.area_ha ?? 10,
      owner_id: farm.owner_id ?? "",
    })
    setEditFarm(farm.id)
  }

  const saveFarm = async () => {
    setLoading(true)
    try {
      const isNew = editFarm === "new"
      const url   = isNew
        ? "http://localhost:8080/api/v1/admin/farms"
        : `http://localhost:8080/api/v1/admin/farms/${editFarm}`
      const res = await authFetch(url, {
        method: isNew ? "POST" : "PUT",
        body: JSON.stringify({
          ...farmForm,
          owner_id: farmForm.owner_id || null,
          area_ha:  parseFloat(farmForm.area_ha) || 0,
        }),
      })
      const data = await res.json()
      if (!res.ok) throw new Error(data.error || "Save failed")
      flash("ok", isNew ? `Farm ${farmForm.id} created` : `Farm ${editFarm} updated`)
      setEditFarm(null)
      loadFarms()
    } catch (e) {
      flash("err", e.message)
    } finally {
      setLoading(false)
    }
  }

  const deleteFarm = async (farmId) => {
    if (!confirm(`Delete farm ${farmId}? This cannot be undone.`)) return
    const res = await authFetch(`http://localhost:8080/api/v1/admin/farms/${farmId}`, {
      method: "DELETE",
    })
    if (res.ok) { flash("ok", `Farm ${farmId} deleted`); loadFarms() }
    else flash("err", "Delete failed")
  }

  // ── Farm assignment ────────────────────────────────────────────────────────
  const openAssign = (user) => {
    setAssignUser(user)
    const owned = farms.filter(f => f.owner_id === user.id).map(f => f.id)
    setAssignedFarms(owned)
  }

  const saveAssign = async () => {
    setLoading(true)
    try {
      const res = await authFetch(
        `http://localhost:8080/api/v1/admin/users/${assignUser.id}/assign-farm`,
        { method: "PUT", body: JSON.stringify({ farm_ids: assignedFarms }) }
      )
      const data = await res.json()
      if (!res.ok) throw new Error(data.error || "Assign failed")
      flash("ok", `Assigned ${assignedFarms.length} farm(s) to ${assignUser.name}`)
      setAssignUser(null)
      loadFarms()
    } catch (e) {
      flash("err", e.message)
    } finally {
      setLoading(false)
    }
  }

  const toggleFarmAssign = (farmId) => {
    setAssignedFarms(prev =>
      prev.includes(farmId) ? prev.filter(f => f !== farmId) : [...prev, farmId]
    )
  }

  // ── Render ─────────────────────────────────────────────────────────────────
  return (
    <div className="admin-overlay" onClick={e => e.target === e.currentTarget && onClose()}>
      <div className="admin-panel">

        {/* Header */}
        <div className="admin-header">
          <div>
            <h2 className="admin-title">⚙ Admin Panel</h2>
            <p className="admin-sub">Manage farms and users</p>
          </div>
          <button className="admin-close" onClick={onClose}>✕</button>
        </div>

        {/* Flash message */}
        {msg && (
          <div className={`admin-flash ${msg.type}`}>{msg.text}</div>
        )}

        {/* Tabs */}
        <div className="admin-tabs">
          <button className={`admin-tab ${tab === "farms" ? "active" : ""}`}
            onClick={() => setTab("farms")}>
            🌾 Farms ({farms.length})
          </button>
          <button className={`admin-tab ${tab === "users" ? "active" : ""}`}
            onClick={() => setTab("users")}>
            👤 Users ({users.length})
          </button>
        </div>

        {/* ── Farms tab ── */}
        {tab === "farms" && (
          <div className="admin-content">
            <div className="admin-toolbar">
              <span className="admin-section-label">All Farms</span>
              <button className="admin-add-btn" onClick={openNewFarm}>+ Add Farm</button>
            </div>

            <div className="admin-table">
              <div className="admin-table-head">
                <span>ID</span><span>Name</span><span>Crop</span>
                <span>Region</span><span>Owner</span><span>Actions</span>
              </div>
              {farms.map(farm => {
                const owner = users.find(u => u.id === farm.owner_id)
                return (
                  <div key={farm.id} className="admin-table-row">
                    <span className="admin-cell-mono">{farm.id}</span>
                    <span>{farm.name}</span>
                    <span>{farm.crop}</span>
                    <span>{farm.region}</span>
                    <span className="admin-cell-owner">
                      {owner
                        ? <><span className={`role-dot role-${owner.role}`} />{owner.name}</>
                        : <span className="admin-unassigned">unassigned</span>
                      }
                    </span>
                    <span className="admin-actions">
                      <button className="admin-action-btn edit"
                        onClick={() => openEditFarm(farm)}>Edit</button>
                      <button className="admin-action-btn delete"
                        onClick={() => deleteFarm(farm.id)}>Delete</button>
                    </span>
                  </div>
                )
              })}
            </div>
          </div>
        )}

        {/* ── Users tab ── */}
        {tab === "users" && (
          <div className="admin-content">
            <div className="admin-toolbar">
              <span className="admin-section-label">All Users</span>
            </div>

            <div className="admin-table users-table">
              <div className="admin-table-head users-head">
                <span>Name</span>
                <span>Email</span>
                <span>Role</span>
                <span>Assigned Farms</span>
                <span>Actions</span>
              </div>
              {users.map(user => {
                const userFarms = farms.filter(f => f.owner_id === user.id)
                return (
                  <div key={user.id} className="admin-table-row users-row">
                    <span className="user-name-cell">{user.name}</span>
                    <span className="admin-cell-mono">{user.email}</span>
                    <span>
                      <span className={`user-role role-${user.role}`}>{user.role}</span>
                    </span>
                    <span className="admin-cell-farms">
                      {userFarms.length > 0
                        ? userFarms.map(f => (
                            <span key={f.id} className="farm-chip">{f.id}</span>
                          ))
                        : <span className="admin-unassigned">none</span>
                      }
                    </span>
                    <span className="admin-actions">
                      <button className="admin-action-btn edit"
                        onClick={() => openAssign(user)}>Assign Farms</button>
                    </span>
                  </div>
                )
              })}
            </div>
          </div>
        )}

        {/* ── Farm form modal ── */}
        {editFarm !== null && (
          <div className="admin-modal-overlay" onClick={e => e.target === e.currentTarget && setEditFarm(null)}>
            <div className="admin-modal">
              <h3 className="admin-modal-title">
                {editFarm === "new" ? "Add New Farm" : `Edit ${editFarm}`}
              </h3>

              <div className="admin-form">
                {editFarm === "new" && (
                  <div className="admin-field">
                    <label>Farm ID</label>
                    <input placeholder="e.g. FARM-011" value={farmForm.id}
                      onChange={e => setFarmForm(p => ({ ...p, id: e.target.value }))} />
                  </div>
                )}
                <div className="admin-field">
                  <label>Farm Name</label>
                  <input placeholder="e.g. Green Valley Farm" value={farmForm.name}
                    onChange={e => setFarmForm(p => ({ ...p, name: e.target.value }))} />
                </div>
                <div className="admin-field-row">
                  <div className="admin-field">
                    <label>Crop</label>
                    <select value={farmForm.crop}
                      onChange={e => setFarmForm(p => ({ ...p, crop: e.target.value }))}>
                      {CROPS.map(c => <option key={c}>{c}</option>)}
                    </select>
                  </div>
                  <div className="admin-field">
                    <label>Region</label>
                    <select value={farmForm.region}
                      onChange={e => setFarmForm(p => ({ ...p, region: e.target.value }))}>
                      {REGIONS.map(r => <option key={r}>{r}</option>)}
                    </select>
                  </div>
                </div>
                <div className="admin-field-row">
                  <div className="admin-field">
                    <label>Area (ha)</label>
                    <input type="number" value={farmForm.area_ha}
                      onChange={e => setFarmForm(p => ({ ...p, area_ha: e.target.value }))} />
                  </div>
                  <div className="admin-field">
                    <label>Assign to User</label>
                    <select value={farmForm.owner_id}
                      onChange={e => setFarmForm(p => ({ ...p, owner_id: e.target.value }))}>
                      <option value="">— unassigned —</option>
                      {users.map(u => (
                        <option key={u.id} value={u.id}>{u.name} ({u.role})</option>
                      ))}
                    </select>
                  </div>
                </div>
              </div>

              <div className="admin-modal-footer">
                <button className="admin-cancel-btn" onClick={() => setEditFarm(null)}>Cancel</button>
                <button className="admin-save-btn" onClick={saveFarm} disabled={loading}>
                  {loading ? "Saving…" : "Save Farm"}
                </button>
              </div>
            </div>
          </div>
        )}

        {/* ── Assign farms modal ── */}
        {assignUser && (
          <div className="admin-modal-overlay" onClick={e => e.target === e.currentTarget && setAssignUser(null)}>
            <div className="admin-modal">
              <h3 className="admin-modal-title">
                Assign Farms to {assignUser.name}
              </h3>
              <p className="admin-modal-sub">
                Select which farms this user can access
              </p>

              <div className="assign-farm-grid">
                {farms.map(farm => (
                  <label key={farm.id} className="assign-farm-item">
                    <input type="checkbox"
                      checked={assignedFarms.includes(farm.id)}
                      onChange={() => toggleFarmAssign(farm.id)} />
                    <span className="assign-farm-id">{farm.id}</span>
                    <span className="assign-farm-name">{farm.name}</span>
                    <span className="assign-farm-crop">{farm.crop}</span>
                  </label>
                ))}
              </div>

              <div className="admin-modal-footer">
                <button className="admin-cancel-btn" onClick={() => setAssignUser(null)}>Cancel</button>
                <button className="admin-save-btn" onClick={saveAssign} disabled={loading}>
                  {loading ? "Saving…" : `Assign ${assignedFarms.length} Farm(s)`}
                </button>
              </div>
            </div>
          </div>
        )}

      </div>
    </div>
  )
}

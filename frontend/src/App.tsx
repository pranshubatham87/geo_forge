import React, { useEffect, useRef, useState } from 'react'
import LiveMap from './components/LiveMap'
import HeatmapLayer from './components/HeatmapLayer'
import AnalyticsDashboard from './components/AnalyticsDashboard'
import GeofenceLayer from './components/GeofenceLayer'
import { login, fetchGeofences, type GeofenceResponse } from './services/api'
import { GeoStreamWebSocket, type WSNotification } from './services/websocket'

const HOUR_AGO = new Date(Date.now() - 3600_000).toISOString()
const NOW = new Date().toISOString()

type Tab = 'map' | 'heatmap' | 'analytics' | 'geofences'

function LoginForm({ onLogin }: { onLogin: (token: string) => void }) {
  const [email, setEmail] = useState('')
  const [password, setPassword] = useState('')
  const [error, setError] = useState<string | null>(null)
  const [loading, setLoading] = useState(false)

  async function handleSubmit(e: React.FormEvent) {
    e.preventDefault()
    setLoading(true)
    setError(null)
    try {
      const { access_token } = await login(email, password)
      localStorage.setItem('geostream_token', access_token)
      onLogin(access_token)
    } catch {
      setError('Login failed — check your credentials.')
    } finally {
      setLoading(false)
    }
  }

  return (
    <div style={{ display: 'flex', justifyContent: 'center', alignItems: 'center', height: '100vh' }}>
      <form onSubmit={handleSubmit} style={{ background: '#1e293b', padding: 32, borderRadius: 12, width: 360 }}>
        <h1 style={{ marginBottom: 24, fontSize: 22 }}>GeoStream</h1>
        {error && <p style={{ color: '#f87171', marginBottom: 12 }}>{error}</p>}
        <label style={{ display: 'block', marginBottom: 8, fontSize: 13, color: '#94a3b8' }}>Email</label>
        <input
          type="email"
          value={email}
          onChange={(e) => setEmail(e.target.value)}
          required
          style={{ width: '100%', padding: '8px 12px', borderRadius: 6, border: '1px solid #334155', background: '#0f172a', color: '#e2e8f0', marginBottom: 16 }}
        />
        <label style={{ display: 'block', marginBottom: 8, fontSize: 13, color: '#94a3b8' }}>Password</label>
        <input
          type="password"
          value={password}
          onChange={(e) => setPassword(e.target.value)}
          required
          style={{ width: '100%', padding: '8px 12px', borderRadius: 6, border: '1px solid #334155', background: '#0f172a', color: '#e2e8f0', marginBottom: 24 }}
        />
        <button
          type="submit"
          disabled={loading}
          style={{ width: '100%', padding: '10px', borderRadius: 6, background: '#6366f1', color: '#fff', border: 'none', cursor: 'pointer', fontWeight: 600 }}
        >
          {loading ? 'Signing in…' : 'Sign in'}
        </button>
      </form>
    </div>
  )
}

export default function App() {
  const [token, setToken] = useState<string | null>(() => localStorage.getItem('geostream_token'))
  const [tab, setTab] = useState<Tab>('map')
  const [notifications, setNotifications] = useState<WSNotification[]>([])
  const [geofences, setGeofences] = useState<GeofenceResponse[]>([])
  const wsRef = useRef<GeoStreamWebSocket | null>(null)

  useEffect(() => {
    if (!token) return

    fetchGeofences().then(setGeofences).catch(console.error)

    const ws = new GeoStreamWebSocket(token)
    ws.onNotification((n) => setNotifications((prev) => [...prev.slice(-199), n]))
    ws.connect()
    wsRef.current = ws

    return () => { ws.disconnect(); wsRef.current = null }
  }, [token])

  function handleLogout() {
    wsRef.current?.disconnect()
    localStorage.removeItem('geostream_token')
    setToken(null)
    setNotifications([])
  }

  if (!token) return <LoginForm onLogin={setToken} />

  const tabs: { id: Tab; label: string }[] = [
    { id: 'map', label: 'Live Map' },
    { id: 'heatmap', label: 'Heatmap' },
    { id: 'analytics', label: 'Analytics' },
    { id: 'geofences', label: 'Geofences' },
  ]

  return (
    <div style={{ display: 'flex', flexDirection: 'column', height: '100vh' }}>
      {/* Header */}
      <header style={{ display: 'flex', alignItems: 'center', padding: '0 20px', height: 52, background: '#1e293b', borderBottom: '1px solid #334155', flexShrink: 0 }}>
        <span style={{ fontWeight: 700, fontSize: 16, marginRight: 32 }}>GeoStream</span>
        {tabs.map((t) => (
          <button
            key={t.id}
            onClick={() => setTab(t.id)}
            style={{
              padding: '6px 14px', marginRight: 4, borderRadius: 6,
              background: tab === t.id ? '#6366f1' : 'transparent',
              color: tab === t.id ? '#fff' : '#94a3b8',
              border: 'none', cursor: 'pointer', fontSize: 13, fontWeight: 500,
            }}
          >
            {t.label}
          </button>
        ))}
        <div style={{ marginLeft: 'auto', display: 'flex', alignItems: 'center', gap: 12 }}>
          <span style={{ fontSize: 12, color: '#64748b' }}>
            {notifications.length} events received
          </span>
          <button
            onClick={handleLogout}
            style={{ padding: '5px 12px', borderRadius: 6, background: '#334155', color: '#94a3b8', border: 'none', cursor: 'pointer', fontSize: 12 }}
          >
            Sign out
          </button>
        </div>
      </header>

      {/* Content */}
      <main style={{ flex: 1, overflow: 'auto', padding: tab === 'map' ? 0 : 20 }}>
        {tab === 'map' && (
          <div style={{ height: '100%' }}>
            <LiveMap notifications={notifications} geofences={geofences} />
          </div>
        )}
        {tab === 'heatmap' && (
          <HeatmapLayer startTime={HOUR_AGO} endTime={NOW} resolution={7} />
        )}
        {tab === 'analytics' && (
          <AnalyticsDashboard startTime={HOUR_AGO} endTime={NOW} />
        )}
        {tab === 'geofences' && (
          <GeofenceLayer geofences={geofences} />
        )}
      </main>
    </div>
  )
}

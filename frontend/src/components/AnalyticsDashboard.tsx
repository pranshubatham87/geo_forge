import React, { useEffect, useState } from 'react'
import { fetchProcessingLag, fetchTraffic, type ProcessingLagResponse, type TrafficResponse } from '../services/api'

const DEFAULT_BBOX = { min_lat: 37.0, max_lat: 38.0, min_lon: -123.0, max_lon: -122.0 }

function StatCard({ label, value }: { label: string; value: string | number | null }) {
  return (
    <div style={{
      background: '#1e293b',
      border: '1px solid #334155',
      borderRadius: 8,
      padding: '16px 20px',
      minWidth: 140,
    }}>
      <div style={{ fontSize: 12, color: '#64748b', marginBottom: 4 }}>{label}</div>
      <div style={{ fontSize: 22, fontWeight: 700, color: '#e2e8f0' }}>
        {value == null ? '—' : typeof value === 'number' ? value.toFixed(2) : value}
      </div>
    </div>
  )
}

interface Props {
  startTime: string
  endTime: string
}

export default function AnalyticsDashboard({ startTime, endTime }: Props) {
  const [lag, setLag] = useState<ProcessingLagResponse | null>(null)
  const [traffic, setTraffic] = useState<TrafficResponse | null>(null)
  const [loading, setLoading] = useState(false)

  useEffect(() => {
    setLoading(true)
    Promise.all([
      fetchProcessingLag(startTime, endTime),
      fetchTraffic(DEFAULT_BBOX, startTime, endTime),
    ])
      .then(([l, t]) => { setLag(l); setTraffic(t) })
      .catch(console.error)
      .finally(() => setLoading(false))
  }, [startTime, endTime])

  if (loading) return <p style={{ color: '#94a3b8' }}>Loading analytics…</p>

  return (
    <div>
      <h3 style={{ marginBottom: 16, color: '#94a3b8', fontSize: 14, textTransform: 'uppercase', letterSpacing: 1 }}>
        Processing Lag
      </h3>
      <div style={{ display: 'flex', gap: 12, flexWrap: 'wrap', marginBottom: 32 }}>
        <StatCard label="Events Processed" value={lag?.event_count ?? '—'} />
        <StatCard label="p50 (s)" value={lag?.p50_seconds ?? null} />
        <StatCard label="p95 (s)" value={lag?.p95_seconds ?? null} />
        <StatCard label="p99 (s)" value={lag?.p99_seconds ?? null} />
        <StatCard label="Max (s)" value={lag?.max_seconds ?? null} />
      </div>

      <h3 style={{ marginBottom: 16, color: '#94a3b8', fontSize: 14, textTransform: 'uppercase', letterSpacing: 1 }}>
        Traffic (default bbox)
      </h3>
      <div style={{ display: 'flex', gap: 12, flexWrap: 'wrap' }}>
        <StatCard label="Total Events" value={traffic?.total_events ?? '—'} />
        <StatCard label="Unique Devices" value={traffic?.unique_devices ?? '—'} />
        <StatCard label="Avg Speed (m/s)" value={traffic?.avg_speed ?? null} />
        <StatCard label="Max Speed (m/s)" value={traffic?.max_speed ?? null} />
      </div>
    </div>
  )
}

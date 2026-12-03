import React from 'react'
import type { GeofenceResponse } from '../services/api'

interface Props {
  geofences: GeofenceResponse[]
}

export default function GeofenceLayer({ geofences }: Props) {
  if (geofences.length === 0) {
    return <p style={{ color: '#94a3b8' }}>No active geofences.</p>
  }

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
      {geofences.map((gf) => (
        <div
          key={gf.id}
          style={{
            background: '#1e293b',
            border: '1px solid #334155',
            borderRadius: 6,
            padding: '8px 12px',
          }}
        >
          <span style={{ fontWeight: 600 }}>{gf.name}</span>
          <span style={{ marginLeft: 12, fontSize: 12, color: '#64748b' }}>
            {gf.id.slice(0, 8)}…
          </span>
          <span
            style={{
              marginLeft: 8,
              fontSize: 11,
              padding: '2px 6px',
              borderRadius: 4,
              background: gf.is_active ? '#16a34a33' : '#dc262633',
              color: gf.is_active ? '#4ade80' : '#f87171',
            }}
          >
            {gf.is_active ? 'active' : 'inactive'}
          </span>
        </div>
      ))}
    </div>
  )
}

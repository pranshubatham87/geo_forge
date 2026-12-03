import React, { useEffect, useState } from 'react'
import { fetchHeatmap, type HeatmapCell } from '../services/api'

interface Props {
  startTime: string
  endTime: string
  resolution?: number
}

export default function HeatmapLayer({ startTime, endTime, resolution = 7 }: Props) {
  const [cells, setCells] = useState<HeatmapCell[]>([])
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    setLoading(true)
    setError(null)
    fetchHeatmap(startTime, endTime, resolution)
      .then((r) => setCells(r.cells))
      .catch((e) => setError(String(e)))
      .finally(() => setLoading(false))
  }, [startTime, endTime, resolution])

  if (loading) return <p style={{ color: '#94a3b8' }}>Loading heatmap…</p>
  if (error) return <p style={{ color: '#f87171' }}>Error: {error}</p>
  if (cells.length === 0) return <p style={{ color: '#94a3b8' }}>No heatmap data for this range.</p>

  const maxCount = Math.max(...cells.map((c) => c.event_count), 1)

  return (
    <div>
      <p style={{ color: '#94a3b8', marginBottom: 8 }}>
        {cells.length} H3 cells (resolution {resolution})
      </p>
      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fill, minmax(220px, 1fr))', gap: 6 }}>
        {cells.slice(0, 100).map((cell) => {
          const intensity = cell.event_count / maxCount
          return (
            <div
              key={cell.h3_cell_id}
              style={{
                background: `rgba(99, 102, 241, ${0.1 + intensity * 0.8})`,
                border: '1px solid #334155',
                borderRadius: 4,
                padding: '6px 10px',
                fontSize: 12,
              }}
            >
              <div style={{ fontFamily: 'monospace', fontSize: 11, color: '#94a3b8' }}>
                {cell.h3_cell_id}
              </div>
              <div>
                <strong>{cell.event_count}</strong> events ·{' '}
                {cell.avg_speed != null ? `${cell.avg_speed.toFixed(1)} m/s avg` : 'no speed'}
              </div>
            </div>
          )
        })}
      </div>
    </div>
  )
}

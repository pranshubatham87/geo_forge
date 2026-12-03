import React, { useEffect, useRef, useState } from 'react'
import { MapContainer, TileLayer, Marker, Popup, GeoJSON } from 'react-leaflet'
import L from 'leaflet'
import type { WSNotification } from '../services/websocket'
import type { GeofenceResponse } from '../services/api'
import 'leaflet/dist/leaflet.css'

// Fix default marker icon path broken by Vite bundling
delete (L.Icon.Default.prototype as unknown as Record<string, unknown>)._getIconUrl
L.Icon.Default.mergeOptions({
  iconRetinaUrl: 'https://unpkg.com/leaflet@1.9.4/dist/images/marker-icon-2x.png',
  iconUrl: 'https://unpkg.com/leaflet@1.9.4/dist/images/marker-icon.png',
  shadowUrl: 'https://unpkg.com/leaflet@1.9.4/dist/images/marker-shadow.png',
})

interface DevicePosition {
  deviceId: string
  lat: number
  lon: number
  transitionType: 'ENTER' | 'EXIT'
  timestamp: string
}

interface Props {
  notifications: WSNotification[]
  geofences: GeofenceResponse[]
}

export default function LiveMap({ notifications, geofences }: Props) {
  const [devices, setDevices] = useState<Map<string, DevicePosition>>(new Map())

  useEffect(() => {
    // We don't have exact coordinates from WS notifications (only device_id + geofence_id)
    // so we show a marker at a fixed offset as a demo — in production the event payload
    // would carry lat/lon. Here we just track transitions per device.
    if (notifications.length === 0) return
    const latest = notifications[notifications.length - 1]
    setDevices((prev) => {
      const next = new Map(prev)
      next.set(latest.device_id, {
        deviceId: latest.device_id,
        lat: 37.7749 + Math.random() * 0.05,
        lon: -122.4194 + Math.random() * 0.05,
        transitionType: latest.transition_type as 'ENTER' | 'EXIT',
        timestamp: latest.event_timestamp,
      })
      return next
    })
  }, [notifications])

  const geofenceData: GeoJSON.FeatureCollection = {
    type: 'FeatureCollection',
    features: geofences.map((gf) => ({
      type: 'Feature',
      properties: { name: gf.name },
      geometry: gf.geometry,
    })),
  }

  return (
    <div style={{ height: '100%', minHeight: 400 }}>
      <MapContainer
        center={[37.7749, -122.4194]}
        zoom={12}
        style={{ height: '100%', width: '100%' }}
      >
        <TileLayer
          attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>'
          url="https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png"
        />

        {geofences.length > 0 && (
          <GeoJSON
            key={geofences.map((g) => g.id).join(',')}
            data={geofenceData}
            style={{ color: '#6366f1', weight: 2, fillOpacity: 0.1 }}
          />
        )}

        {Array.from(devices.values()).map((d) => (
          <Marker key={d.deviceId} position={[d.lat, d.lon]}>
            <Popup>
              <strong>Device:</strong> {d.deviceId.slice(0, 8)}…<br />
              <strong>Last:</strong> {d.transitionType} @ {d.timestamp}
            </Popup>
          </Marker>
        ))}
      </MapContainer>
    </div>
  )
}

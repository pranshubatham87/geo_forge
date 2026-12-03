import axios from 'axios'

const api = axios.create({ baseURL: '/v1' })

api.interceptors.request.use((config) => {
  const token = localStorage.getItem('geostream_token')
  if (token) config.headers.Authorization = `Bearer ${token}`
  return config
})

export interface LoginResponse {
  access_token: string
  token_type: string
}

export async function login(email: string, password: string): Promise<LoginResponse> {
  const params = new URLSearchParams({ username: email, password })
  const { data } = await api.post<LoginResponse>('/auth/login', params, {
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
  })
  return data
}

export interface HeatmapCell {
  h3_cell_id: string
  h3_resolution: number
  event_count: number
  device_count: number
  avg_speed: number | null
}

export interface HeatmapResponse {
  resolution: number
  start_time: string
  end_time: string
  cell_count: number
  cells: HeatmapCell[]
}

export async function fetchHeatmap(
  startTime: string,
  endTime: string,
  resolution = 7,
): Promise<HeatmapResponse> {
  const { data } = await api.get<HeatmapResponse>('/analytics/heatmap', {
    params: { start_time: startTime, end_time: endTime, resolution },
  })
  return data
}

export interface BoundingBox {
  min_lat: number
  max_lat: number
  min_lon: number
  max_lon: number
}

export interface TrafficResponse {
  total_events: number
  unique_devices: number
  avg_speed: number | null
  max_speed: number | null
  earliest_event: string | null
  latest_event: string | null
}

export async function fetchTraffic(
  bbox: BoundingBox,
  startTime: string,
  endTime: string,
): Promise<TrafficResponse> {
  const { data } = await api.get<TrafficResponse>('/analytics/traffic', {
    params: { ...bbox, start_time: startTime, end_time: endTime },
  })
  return data
}

export interface GeofenceResponse {
  id: string
  name: string
  geometry: GeoJSON.Polygon
  is_active: boolean
}

export async function fetchGeofences(): Promise<GeofenceResponse[]> {
  const { data } = await api.get<GeofenceResponse[]>('/geofences')
  return data
}

export interface ProcessingLagResponse {
  event_count: number
  p50_seconds: number | null
  p95_seconds: number | null
  p99_seconds: number | null
  avg_seconds: number | null
  max_seconds: number | null
}

export async function fetchProcessingLag(
  startTime: string,
  endTime: string,
): Promise<ProcessingLagResponse> {
  const { data } = await api.get<ProcessingLagResponse>('/analytics/processing-lag', {
    params: { start_time: startTime, end_time: endTime },
  })
  return data
}

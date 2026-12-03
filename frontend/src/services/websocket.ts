export interface WSNotification {
  notification_type: string
  tenant_id: string
  device_id: string
  geofence_id: string
  transition_type: 'ENTER' | 'EXIT'
  event_timestamp: string
  triggering_event_id: string
}

type NotificationHandler = (n: WSNotification) => void

const BASE_DELAY_MS = 1000
const MAX_DELAY_MS = 30000

export class GeoStreamWebSocket {
  private ws: WebSocket | null = null
  private token: string
  private handlers: NotificationHandler[] = []
  private reconnectAttempt = 0
  private stopped = false

  constructor(token: string) {
    this.token = token
  }

  connect(): void {
    this.stopped = false
    this._open()
  }

  disconnect(): void {
    this.stopped = true
    this.ws?.close(1000)
    this.ws = null
  }

  onNotification(handler: NotificationHandler): () => void {
    this.handlers.push(handler)
    return () => {
      this.handlers = this.handlers.filter((h) => h !== handler)
    }
  }

  private _open(): void {
    const protocol = window.location.protocol === 'https:' ? 'wss' : 'ws'
    const url = `${protocol}://${window.location.host}/v1/ws?token=${encodeURIComponent(this.token)}`
    this.ws = new WebSocket(url)

    this.ws.onopen = () => {
      this.reconnectAttempt = 0
    }

    this.ws.onmessage = (event) => {
      try {
        const data = JSON.parse(event.data) as WSNotification
        this.handlers.forEach((h) => h(data))
      } catch {
        // ignore malformed messages
      }
    }

    this.ws.onclose = () => {
      if (!this.stopped) this._scheduleReconnect()
    }

    this.ws.onerror = () => {
      this.ws?.close()
    }
  }

  private _scheduleReconnect(): void {
    const delay = Math.min(BASE_DELAY_MS * 2 ** this.reconnectAttempt, MAX_DELAY_MS)
    this.reconnectAttempt++
    setTimeout(() => {
      if (!this.stopped) this._open()
    }, delay)
  }
}

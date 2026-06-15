/**
 * Coretan Relay — Yjs WebSocket sync server di Cloudflare Workers.
 *
 * Setiap room (papan) dapet Durable Object isolated dengan persistent
 * storage via SQLite. State Yjs di-snapshot ke storage setiap update,
 * jadi user yang join belakangan tetap dapet history lengkap.
 */
import * as Y from 'yjs'
import * as awarenessProtocol from 'y-protocols/awareness'
import * as syncProtocol from 'y-protocols/sync'
import * as encoding from 'lib0/encoding'
import * as decoding from 'lib0/decoding'

const MESSAGE_SYNC = 0
const MESSAGE_AWARENESS = 1

export interface Env {
  Y_ROOM: DurableObjectNamespace
}

function corsHeaders(): HeadersInit {
  return {
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET, OPTIONS',
    'Access-Control-Allow-Headers': '*',
  }
}

export default {
  async fetch(req: Request, env: Env): Promise<Response> {
    if (req.method === 'OPTIONS') {
      return new Response(null, { headers: corsHeaders() })
    }

    const url = new URL(req.url)

    if (url.pathname === '/' || url.pathname === '/health') {
      return new Response(
        JSON.stringify({
          status: 'ok',
          service: 'coretan-relay',
          uptime: 'workers-edge',
        }),
        {
          headers: { ...corsHeaders(), 'Content-Type': 'application/json' },
        },
      )
    }

    const roomName = url.pathname.slice(1)
    if (!roomName) {
      return new Response('Room name required (in URL path)', {
        status: 400,
        headers: corsHeaders(),
      })
    }

    const id = env.Y_ROOM.idFromName(roomName)
    const stub = env.Y_ROOM.get(id)
    return stub.fetch(req)
  },
}

export class YRoom implements DurableObject {
  state: DurableObjectState
  doc: Y.Doc
  awareness: awarenessProtocol.Awareness
  initialized = false
  // Track which awareness client IDs were introduced by each socket
  socketClients = new Map<WebSocket, Set<number>>()
  persistDebounced: number | null = null

  constructor(state: DurableObjectState) {
    this.state = state
    this.doc = new Y.Doc({ gc: true })
    this.awareness = new awarenessProtocol.Awareness(this.doc)
    this.awareness.setLocalState(null)

    // Restore in-memory state from existing WebSocket connections (after hibernation)
    for (const ws of state.getWebSockets()) {
      this.socketClients.set(ws, new Set())
    }
  }

  async ensureInit(): Promise<void> {
    if (this.initialized) return

    await this.state.blockConcurrencyWhile(async () => {
      if (this.initialized) return

      // Hydrate dari storage
      const stored = await this.state.storage.get<ArrayBuffer>('snapshot')
      if (stored) {
        try {
          Y.applyUpdate(this.doc, new Uint8Array(stored), 'storage')
        } catch (e) {
          console.error('Restore snapshot failed', e)
        }
      }

      // Broadcast doc updates + persist
      this.doc.on('update', (update: Uint8Array, origin: unknown) => {
        if (origin !== 'storage') {
          this.broadcastDocUpdate(update, origin)
        }
        this.schedulePersist()
      })

      // Broadcast awareness updates
      this.awareness.on(
        'update',
        (
          changes: { added: number[]; updated: number[]; removed: number[] },
          origin: unknown,
        ) => {
          const changed = [
            ...changes.added,
            ...changes.updated,
            ...changes.removed,
          ]
          this.broadcastAwarenessUpdate(changed, origin)
        },
      )

      this.initialized = true
    })
  }

  /** Debounced storage write — batch updates ke 1 write per 500ms */
  schedulePersist() {
    if (this.persistDebounced !== null) return
    this.persistDebounced = setTimeout(() => {
      this.persistDebounced = null
      this.persistSnapshot().catch((e) =>
        console.error('Persist failed', e),
      )
    }, 500) as unknown as number
  }

  async persistSnapshot() {
    try {
      const snap = Y.encodeStateAsUpdate(this.doc)
      await this.state.storage.put('snapshot', snap.buffer)
    } catch (e) {
      console.error('persistSnapshot error', e)
    }
  }

  async fetch(req: Request): Promise<Response> {
    if (req.headers.get('Upgrade') !== 'websocket') {
      return new Response('Expected WebSocket', {
        status: 426,
        headers: corsHeaders(),
      })
    }

    await this.ensureInit()

    const pair = new WebSocketPair()
    const client = pair[0]
    const server = pair[1]

    // Hibernation API — free CPU saat idle, scale better
    this.state.acceptWebSocket(server)
    this.socketClients.set(server, new Set())

    // Send sync step 1 ke koneksi baru
    const e1 = encoding.createEncoder()
    encoding.writeVarUint(e1, MESSAGE_SYNC)
    syncProtocol.writeSyncStep1(e1, this.doc)
    server.send(encoding.toUint8Array(e1))

    // Send current awareness state
    const awarenessStates = this.awareness.getStates()
    if (awarenessStates.size > 0) {
      const e2 = encoding.createEncoder()
      encoding.writeVarUint(e2, MESSAGE_AWARENESS)
      encoding.writeVarUint8Array(
        e2,
        awarenessProtocol.encodeAwarenessUpdate(
          this.awareness,
          Array.from(awarenessStates.keys()),
        ),
      )
      server.send(encoding.toUint8Array(e2))
    }

    return new Response(null, { status: 101, webSocket: client })
  }

  async webSocketMessage(ws: WebSocket, msg: ArrayBuffer | string) {
    if (typeof msg === 'string') return
    await this.ensureInit()

    try {
      const data = new Uint8Array(msg)
      const decoder = decoding.createDecoder(data)
      const messageType = decoding.readVarUint(decoder)

      switch (messageType) {
        case MESSAGE_SYNC: {
          const encoder = encoding.createEncoder()
          encoding.writeVarUint(encoder, MESSAGE_SYNC)
          syncProtocol.readSyncMessage(decoder, encoder, this.doc, ws)
          if (encoding.length(encoder) > 1) {
            ws.send(encoding.toUint8Array(encoder))
          }
          break
        }
        case MESSAGE_AWARENESS: {
          const update = decoding.readVarUint8Array(decoder)
          const before = new Set(this.awareness.getStates().keys())
          awarenessProtocol.applyAwarenessUpdate(this.awareness, update, ws)
          const after = new Set(this.awareness.getStates().keys())

          // Track client IDs introduced by this socket — biar bisa di-cleanup saat disconnect
          const tracked = this.socketClients.get(ws) ?? new Set<number>()
          after.forEach((c) => {
            if (!before.has(c)) tracked.add(c)
          })
          this.socketClients.set(ws, tracked)
          break
        }
      }
    } catch (e) {
      console.error('Message error', e)
    }
  }

  async webSocketClose(ws: WebSocket) {
    await this.ensureInit()
    const clients = this.socketClients.get(ws)
    if (clients && clients.size > 0) {
      awarenessProtocol.removeAwarenessStates(
        this.awareness,
        Array.from(clients),
        null,
      )
    }
    this.socketClients.delete(ws)
  }

  async webSocketError(ws: WebSocket) {
    await this.webSocketClose(ws)
  }

  broadcastDocUpdate(update: Uint8Array, origin: unknown) {
    const encoder = encoding.createEncoder()
    encoding.writeVarUint(encoder, MESSAGE_SYNC)
    syncProtocol.writeUpdate(encoder, update)
    const data = encoding.toUint8Array(encoder)
    this.broadcast(data, origin)
  }

  broadcastAwarenessUpdate(changed: number[], origin: unknown) {
    if (changed.length === 0) return
    const encoder = encoding.createEncoder()
    encoding.writeVarUint(encoder, MESSAGE_AWARENESS)
    encoding.writeVarUint8Array(
      encoder,
      awarenessProtocol.encodeAwarenessUpdate(this.awareness, changed),
    )
    const data = encoding.toUint8Array(encoder)
    this.broadcast(data, origin)
  }

  broadcast(data: Uint8Array, origin: unknown) {
    for (const ws of this.state.getWebSockets()) {
      if (ws === origin) continue
      try {
        ws.send(data)
      } catch {
        // ignore broken sockets — webSocketClose akan dipanggil
      }
    }
  }
}

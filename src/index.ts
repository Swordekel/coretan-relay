/**
 * Coretan Relay — Yjs WebSocket sync server di Cloudflare Workers.
 *
 * Setiap room (papan) dapet Durable Object isolated dengan persistent
 * storage. State Yjs di-snapshot ke storage setiap update jadi user yang
 * join belakangan tetap dapet history.
 *
 * Pakai non-hibernation WebSocket API supaya:
 * - In-memory Awareness konsisten antar koneksi
 * - State doc tidak hilang antar message
 * - Trade-off: DO billed selama koneksi aktif (acceptable di free tier)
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
          edge: 'cloudflare-workers',
        }),
        { headers: { ...corsHeaders(), 'Content-Type': 'application/json' } },
      )
    }

    const roomName = url.pathname.slice(1).trim()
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
  connections = new Set<WebSocket>()
  // Track awareness client IDs introduced by each socket
  socketClients = new Map<WebSocket, Set<number>>()
  initPromise: Promise<void>

  constructor(state: DurableObjectState) {
    this.state = state
    this.doc = new Y.Doc({ gc: true })
    this.awareness = new awarenessProtocol.Awareness(this.doc)
    this.awareness.setLocalState(null)
    this.initPromise = this.init()
  }

  async init(): Promise<void> {
    // Hydrate doc dari persistent storage
    try {
      const stored = await this.state.storage.get<ArrayBuffer>('snapshot')
      if (stored) {
        Y.applyUpdate(this.doc, new Uint8Array(stored), 'storage')
      }
    } catch (e) {
      console.error('init: failed to restore snapshot', e)
    }

    // Setelah hydrate, attach listeners
    this.doc.on('update', (update: Uint8Array, origin: unknown) => {
      if (origin !== 'storage') {
        this.broadcastDocUpdate(update, origin)
      }
      // Persist setiap update — fire and forget
      void this.persistSnapshot()
    })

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
  }

  async persistSnapshot(): Promise<void> {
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

    await this.initPromise

    const pair = new WebSocketPair()
    const client = pair[0]
    const server = pair[1]

    server.accept()
    this.connections.add(server)
    this.socketClients.set(server, new Set())

    server.addEventListener('message', (event) => {
      void this.handleMessage(server, event.data)
    })

    server.addEventListener('close', () => {
      this.handleClose(server)
    })

    server.addEventListener('error', () => {
      this.handleClose(server)
    })

    // Sync step 1 — server kirim state vector-nya ke client baru
    const e1 = encoding.createEncoder()
    encoding.writeVarUint(e1, MESSAGE_SYNC)
    syncProtocol.writeSyncStep1(e1, this.doc)
    server.send(encoding.toUint8Array(e1))

    // Kirim current awareness state (jika ada user lain)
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

  async handleMessage(ws: WebSocket, msg: unknown): Promise<void> {
    if (typeof msg === 'string') return

    let buffer: Uint8Array
    if (msg instanceof ArrayBuffer) {
      buffer = new Uint8Array(msg)
    } else if (msg instanceof Uint8Array) {
      buffer = msg
    } else {
      return
    }

    try {
      const decoder = decoding.createDecoder(buffer)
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

          const tracked = this.socketClients.get(ws) ?? new Set<number>()
          after.forEach((c) => {
            if (!before.has(c)) tracked.add(c)
          })
          this.socketClients.set(ws, tracked)
          break
        }
      }
    } catch (e) {
      console.error('handleMessage error', e)
    }
  }

  handleClose(ws: WebSocket) {
    const clients = this.socketClients.get(ws)
    if (clients && clients.size > 0) {
      awarenessProtocol.removeAwarenessStates(
        this.awareness,
        Array.from(clients),
        null,
      )
    }
    this.socketClients.delete(ws)
    this.connections.delete(ws)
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
    for (const ws of this.connections) {
      if (ws === origin) continue
      try {
        ws.send(data)
      } catch {
        // socket might be broken — close handler akan cleanup
      }
    }
  }
}

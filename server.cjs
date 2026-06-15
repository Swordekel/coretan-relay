#!/usr/bin/env node

/**
 * Coretan WebSocket Relay
 *
 * Standalone y-websocket sync server untuk papan Coretan kolaboratif.
 * Pakai port dari env PORT (Render set otomatis) atau default 1234.
 *
 * Setiap room (papan) di-handle in-memory dengan Yjs. State disimpan di RAM
 * — kalau server restart (cold start setelah sleep), papan yang gak diakses
 * akan ke-flush. Client tetap punya copy di IndexedDB.
 */
const http = require('http')
const WebSocket = require('ws')
const { setupWSConnection } = require('y-websocket/bin/utils')

const HOST = process.env.HOST || '0.0.0.0'
const PORT = Number(process.env.PORT) || 1234

const server = http.createServer((req, res) => {
  // Health check endpoint untuk Render
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'application/json' })
    res.end(
      JSON.stringify({
        status: 'ok',
        service: 'coretan-relay',
        uptime: process.uptime(),
        timestamp: new Date().toISOString(),
      }),
    )
    return
  }
  res.writeHead(404)
  res.end('Not found')
})

const wss = new WebSocket.Server({ noServer: true })

wss.on('connection', (conn, req) => {
  setupWSConnection(conn, req, {
    docName: req.url?.slice(1) || 'default',
    gc: true,
  })
})

server.on('upgrade', (request, socket, head) => {
  wss.handleUpgrade(request, socket, head, (ws) => {
    wss.emit('connection', ws, request)
  })
})

server.listen(PORT, HOST, () => {
  console.log(`✓ Coretan relay listening on ws://${HOST}:${PORT}`)
})

// Graceful shutdown
process.on('SIGTERM', () => {
  console.log('SIGTERM received, closing server...')
  server.close(() => process.exit(0))
})

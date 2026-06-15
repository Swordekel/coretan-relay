# 🛜 Coretan Relay

Yjs WebSocket sync relay untuk [Coretan](https://github.com/Swordekel/coretan) whiteboard.

Deploy ke **Cloudflare Workers + Durable Objects** — free, always-on, scalable globally via CF edge network.

## Apa ini?

Setiap papan (room) di Coretan dapet 1 Durable Object instance. Worker handle WebSocket connections, broadcast updates antar peer, dan persist Yjs doc state ke storage SQLite. Hasilnya:

- ✅ Real-time sync cross-device tanpa NAT issues
- ✅ Late joiner liat history coretan sebelumnya
- ✅ Persistent state (papan tetap ada walau semua user offline)
- ✅ Free 100k requests/day + 1M DO ops/month (cukup banget)
- ✅ No sleep, no cold start

## Deploy

1. Sign up di [cloudflare.com](https://cloudflare.com) — gratis, gak butuh CC untuk Workers free tier
2. Login via CLI:
   ```bash
   npm install
   npx wrangler login
   ```
   (akan buka browser, klik authorize)
3. Deploy:
   ```bash
   npx wrangler deploy
   ```
4. URL output akan kayak: `https://coretan-relay.<username>.workers.dev`
5. Pakai URL itu di Coretan: `wss://coretan-relay.<username>.workers.dev`

## Run Lokal (Dev)

```bash
npm install
npm run dev
# → ws://localhost:8787
```

## Limitasi Free Tier

- 100,000 requests/day (1 WebSocket = 1 request)
- 1M Durable Object operations/month
- 5GB storage per DO
- Untuk portofolio/personal: lebih dari cukup

## Stack

- [Yjs](https://github.com/yjs/yjs) — CRDT untuk shared state
- [y-protocols](https://github.com/yjs/y-protocols) — sync & awareness protocol
- [Cloudflare Workers](https://workers.cloudflare.com/) — serverless edge runtime
- [Durable Objects](https://developers.cloudflare.com/durable-objects/) — stateful WebSocket coordination

## Lisensi

MIT

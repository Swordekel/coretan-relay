# 🛜 Coretan Relay

WebSocket sync server untuk [Coretan](https://github.com/Swordekel/coretan) — whiteboard kolaboratif real-time.

## Apa ini?

Server `y-websocket` sederhana yang nge-relay update Yjs antar device. Karena WebRTC P2P sering gagal cross-NAT (HP di mobile data ↔ laptop di WiFi rumah), server ini jadi titik temu yang reliable.

## Deploy ke Render (Free)

1. Sign up di [render.com](https://render.com) — gratis, gak butuh CC, login pakai GitHub
2. Klik **"New +" → "Web Service"**
3. Connect repo ini: **`Swordekel/coretan-relay`**
4. Render auto-detect setting dari `render.yaml`:
   - Runtime: Node
   - Plan: **Free**
   - Region: Singapore
   - Start command: `npm start`
5. Klik **"Create Web Service"**
6. Tunggu deploy ~3 menit
7. Catat URL-nya (format: `https://coretan-relay-XXXX.onrender.com`)

## Catatan Free Tier

- ✅ 750 jam/bulan free (cukup untuk 1 service 24/7)
- ⚠️ Sleep setelah 15 menit idle → cold start ~30 detik kalau lama gak dipake
- 💾 Yjs doc state in-memory only (client punya IndexedDB backup)

Untuk production yang gak boleh ada cold start, upgrade ke Render Starter ($7/bulan) atau migrate ke Cloudflare Workers + Durable Objects.

## Run Lokal

```bash
npm install
npm start
# → ws://localhost:1234
```

## Stack

- `y-websocket` — Yjs official websocket sync server
- `ws` — WebSocket library
- Node.js 20+

## Lisensi

MIT

# restro-delivery-worker

Standalone Node.js (TypeScript) + Redis delivery worker for `restro-POS`.

## Features
- High-frequency rider GPS ingestion (`POST /location`) with accuracy, monotonic timestamp, implied-speed (`<= 120 km/h`), and per-rider rate-limit checks (`1 ping / 2s`).
- Ref-counted Redis Pub/Sub fanout over WebSocket (`WS /ws?deliveryId=...&token=...`) with 30s keep-alive pings.
- Delivery OTP hash cache & attempt lockout guard (`5 fails -> 10m lockout`) that fails open to Postgres on cache miss or Redis outage.
- Background checkpoint flusher (`45s` interval) posting HMAC-signed batches to `${MAIN_API_URL}/api/internal/delivery-checkpoints` with automatic re-queueing on failure.
- DB-free & Redis-free `GET /health` endpoint for Render health checks and keep-alive cron jobs.

## Local Setup
```bash
cp .env.example .env
npm install
npm run dev
```

## Build & Run
```bash
npm run build
npm start
```

## Render Free Tier Deployment
1. Create a **Key Value (Redis)** instance in **Singapore** (same region as Supabase `ap-southeast-1`) on the **Free** plan and copy its **Internal Redis URL**.
2. Create a **Web Service** from this repository in **Singapore**:
   - **Build Command:** `npm install && npm run build`
   - **Start Command:** `npm start`
   - **Health Check Path:** `/health`
   - **Plan:** Free
3. Configure env vars from `.env.example` (`REDIS_URL`, `AUTH_SECRET`, `MAIN_API_URL`, `WORKER_SHARED_SECRET`, `ALLOWED_ORIGINS`).
4. Set up a `cron-job.org` GET cron every 10 minutes (`*/10 * * * *`) against `https://<service>.onrender.com/health`.

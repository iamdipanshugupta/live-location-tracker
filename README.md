# 🌍 LiveTrack — Real-Time Location Tracker

A production-grade real-time location sharing system with OIDC/OAuth 2.0 authentication, Socket.IO, and Kafka as the backbone of the event pipeline.

---


## 🗺️ Project Overview

LiveTrack lets authenticated users share their GPS location in real-time and see other users moving on a live map. The system is built around an **event-driven architecture** where Kafka decouples location ingestion from downstream consumers.

### Why Kafka?

Direct DB writes on every socket event become expensive at scale:
- **100k riders × 1 write/5s = 20,000 DB writes/second** — most databases can't sustain this
- DB spikes cause socket handler latency — users see stale positions
- Adding analytics, alerting, or audit logging means touching the socket handler

With Kafka:
- The socket handler just **publishes and returns** — no I/O blocking
- Two independent consumer groups read the same stream: one broadcasts to sockets, one handles persistence
- Adding new consumers (analytics, alerting, geofencing) requires **zero changes** to existing code
- Events are retained and replayable; processors can catch up after downtime

---

## 🧰 Tech Stack

| Layer | Technology |
|---|---|
| **Auth** | OIDC / OAuth 2.0 via `openid-client` (Google, Auth0, Keycloak, etc.) |
| **Backend** | Node.js + Express |
| **Real-time** | Socket.IO |
| **Event Bus** | Apache Kafka (via KafkaJS) |
| **Map** | Leaflet.js + CartoDB Dark tiles |
| **Session** | `express-session` (server-side cookies) |
| **Infrastructure** | Docker Compose (Zookeeper + Kafka) |

---

## 🏗️ Architecture & Event Flow

```
Browser (authenticated)
    │
    │  socket.emit('client:location:update', { lat, lng })
    ▼
Socket.IO Server  ─── auth middleware verifies session ───►  Reject if unauthenticated
    │
    │  Validates location data (bounds check, dedup)
    │
    ▼
Kafka Producer  ──►  [location-updates topic, key=userId]
                              │
              ┌───────────────┴───────────────┐
              ▼                               ▼
   Consumer Group:                 Consumer Group:
   socket-server-8000              database-processor
              │                               │
   io.emit('server:location:update')     Batch INSERT simulation
   → all connected sockets               (in-memory / DB)
```

### Consumer Groups Explained

- **`socket-server-{PORT}`** — One per server instance. Receives ALL events (each instance gets a copy) and broadcasts to its connected sockets. Enables horizontal scaling of the socket tier.
- **`database-processor`** — A single process (or pool of workers). Shares load across partitions. Batches writes to reduce DB pressure.

---

## ⚙️ Setup

### Prerequisites

- Node.js 18+
- Docker & Docker Compose

### 1. Clone and install

```bash
git clone https://github.com/YOUR_USERNAME/live-location-tracker.git
cd live-location-tracker
npm install
```

### 2. Configure environment

```bash
cp .env.example .env
# Edit .env with your values (see Environment Variables section below)
```

### 3. Start Kafka

```bash
docker compose up -d
# Wait ~20 seconds for Kafka to be ready

# Optional: open Kafka UI at http://localhost:8080
docker compose --profile debug up -d
```

### 4. Create Kafka topics

```bash
node src/kafka-admin.js
```

### 5. Start the socket server

```bash
npm start
# → http://localhost:8000
```

### 6. Start the database processor (separate terminal)

```bash
npm run db-processor
```

---

## 🔐 Environment Variables

```env
# Server
PORT=8000
SESSION_SECRET=your-super-secret-session-key-change-this

# OIDC / OAuth 2.0 — set these for real auth; omit for demo mode
OIDC_ISSUER=https://accounts.google.com
OIDC_CLIENT_ID=your-google-client-id.apps.googleusercontent.com
OIDC_CLIENT_SECRET=your-google-client-secret
OIDC_REDIRECT_URI=http://localhost:8000/auth/callback

# App
APP_URL=http://localhost:8000

# Kafka
KAFKA_BROKER=localhost:9092
KAFKA_CLIENT_ID=live-location-tracker

# Tuning
LOCATION_UPDATE_INTERVAL=5000   # ms between location polls
STALE_TIMEOUT=30000             # ms before inactive user removed from map
```

---

## 🔑 OIDC Auth Setup (Google Example)

1. Go to [Google Cloud Console → APIs & Credentials](https://console.cloud.google.com/apis/credentials)
2. Create an **OAuth 2.0 Client ID** (Web Application)
3. Add Authorized Redirect URI: `http://localhost:8000/auth/callback`
4. Copy Client ID and Client Secret into `.env`

### Using Auth0

```env
OIDC_ISSUER=https://YOUR_TENANT.auth0.com
OIDC_CLIENT_ID=YOUR_AUTH0_CLIENT_ID
OIDC_CLIENT_SECRET=YOUR_AUTH0_CLIENT_SECRET
OIDC_REDIRECT_URI=http://localhost:8000/auth/callback
```

### Demo Mode (no OIDC setup needed)

If `OIDC_CLIENT_ID` is not set, the app runs in **demo mode**: visiting `/auth/login` auto-creates a random demo user. Perfect for local testing.

---

## 📡 Socket Event Reference

### Client → Server

| Event | Payload | Description |
|---|---|---|
| `client:location:update` | `{ latitude, longitude }` | Send current GPS position |

### Server → Client

| Event | Payload | Description |
|---|---|---|
| `server:snapshot` | `[{ userId, name, avatar, latitude, longitude, timestamp }]` | Full state on connect |
| `server:location:update` | `{ userId, name, avatar, latitude, longitude, timestamp }` | Another user moved |
| `server:user:left` | `{ userId }` | User disconnected or went stale |
| `server:error` | `{ code, message }` | Validation or publish error |

---

## 📨 Kafka Event Schema

**Topic:** `location-updates`  
**Partitions:** 2  
**Key:** `userId` (ensures ordering per user)

```json
{
  "userId": "google-sub-or-demo-id",
  "name": "Jane Doe",
  "avatar": "https://...",
  "latitude": 28.61394,
  "longitude": 77.20902,
  "timestamp": 1714752000000
}
```

---

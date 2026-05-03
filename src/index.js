

import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import 'dotenv/config';
import express from 'express';
import session from 'express-session';
import { Server } from 'socket.io';

import { kafkaClient, TOPICS } from './kafka-client.js';
import { initOIDC, buildAuthRouter, socketAuthMiddleware } from './auth.js';
import { validateLocation, DedupeCache } from './location-validator.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

const PORT = parseInt(process.env.PORT || '8000', 10);
const STALE_TIMEOUT_MS = parseInt(process.env.STALE_TIMEOUT || '30000', 10);
const LOCATION_UPDATE_INTERVAL = parseInt(process.env.LOCATION_UPDATE_INTERVAL || '5000', 10);

async function main() {
  // ── Express + Session ────────────────────────────────────────────────────
  const app = express();
  const server = http.createServer(app);

  const sessionMiddleware = session({
    secret: process.env.SESSION_SECRET || 'dev-secret-change-me',
    resave: false,
    saveUninitialized: false,
    cookie: {
      secure: false, // set true if behind HTTPS in production
      httpOnly: true,
      maxAge: 24 * 60 * 60 * 1000, // 1 day
    },
  });

  app.use(express.json());
  app.use(sessionMiddleware);

  // ── OIDC Init ────────────────────────────────────────────────────────────
  await initOIDC();

  // ── Auth Routes ──────────────────────────────────────────────────────────
  app.use('/auth', buildAuthRouter());

  // ── Static Frontend ──────────────────────────────────────────────────────
  app.use(express.static(path.join(__dirname, '..', 'public')));

  // Health check (useful for Docker/k8s probes)
  app.get('/health', (req, res) => res.json({ healthy: true, ts: Date.now() }));

  // Config endpoint — tells the client what intervals to use
  app.get('/config', (req, res) =>
    res.json({
      locationUpdateInterval: LOCATION_UPDATE_INTERVAL,
      staleTimeout: STALE_TIMEOUT_MS,
    }),
  );

  // ── Socket.IO ────────────────────────────────────────────────────────────
  const io = new Server(server, {
    cors: { origin: '*' },
  });

  // Auth guard: every socket must have a valid session
  io.use(socketAuthMiddleware(sessionMiddleware));

  // ── Kafka Producer ───────────────────────────────────────────────────────
  const producer = kafkaClient.producer({
    allowAutoTopicCreation: true,
    transactionTimeout: 30000,
  });
  await producer.connect();
  console.log('[Kafka Producer] Connected.');

  // ── Kafka Consumer (socket-broadcast group) ──────────────────────────────
  // Each server instance gets its own consumer group so all instances
  // receive every message and can broadcast to their connected sockets.
  const socketConsumer = kafkaClient.consumer({
    groupId: `socket-server-${PORT}`,
    sessionTimeout: 30000,
    heartbeatInterval: 3000,
  });
  await socketConsumer.connect();
  await socketConsumer.subscribe({ topics: [TOPICS.LOCATION_UPDATES], fromBeginning: false });

  await socketConsumer.run({
    eachMessage: async ({ message, heartbeat }) => {
      try {
        const data = JSON.parse(message.value.toString());

        // Validate the message from Kafka before broadcasting
        if (!data.userId || typeof data.latitude !== 'number' || typeof data.longitude !== 'number') {
          console.warn('[KafkaConsumer:socket] Skipping malformed message:', data);
          return;
        }

        io.emit('server:location:update', {
          userId: data.userId,
          name: data.name,
          avatar: data.avatar,
          latitude: data.latitude,
          longitude: data.longitude,
          timestamp: data.timestamp,
        });
      } catch (err) {
        console.error('[KafkaConsumer:socket] Parse error:', err.message);
      }
      await heartbeat();
    },
  });

  console.log('[Kafka Consumer:socket] Listening on', TOPICS.LOCATION_UPDATES);

  // ── Active users registry ─────────────────────────────────────────────────
  // userId → { name, avatar, latitude, longitude, lastSeen, socketIds: Set }
  // We key by userId (from OIDC sub claim) NOT socket.id so that the same
  // user on multiple tabs / devices appears as one marker on the map.
  const activeUsers = new Map();

  // Deduplication cache — don't re-publish identical coords within 2s
  const dedupe = new DedupeCache(2000);

  // Stale-user sweep: remove users who haven't sent a location in STALE_TIMEOUT_MS
  const staleInterval = setInterval(() => {
    const now = Date.now();
    for (const [userId, info] of activeUsers) {
      if (now - info.lastSeen > STALE_TIMEOUT_MS) {
        activeUsers.delete(userId);
        dedupe.delete(userId);
        io.emit('server:user:left', { userId });
        console.log(`[Stale] Removed ${userId} (${info.name}) after ${STALE_TIMEOUT_MS}ms inactivity`);
      }
    }
  }, 10_000);

  // ── Socket.IO Connection Handler ──────────────────────────────────────────
  io.on('connection', (socket) => {
    const user = socket.data.user; // injected by socketAuthMiddleware
    console.log(`[Socket] ${user.name} (${user.id}) connected → socket ${socket.id}`);

    // Register socket in active users
    if (!activeUsers.has(user.id)) {
      activeUsers.set(user.id, {
        name: user.name,
        avatar: user.avatar,
        latitude: null,
        longitude: null,
        lastSeen: Date.now(),
        socketIds: new Set([socket.id]),
      });
    } else {
      activeUsers.get(user.id).socketIds.add(socket.id);
    }

    // Send current snapshot of all active users to the newly connected socket
    const snapshot = [];
    for (const [userId, info] of activeUsers) {
      if (info.latitude !== null) {
        snapshot.push({
          userId,
          name: info.name,
          avatar: info.avatar,
          latitude: info.latitude,
          longitude: info.longitude,
          timestamp: info.lastSeen,
        });
      }
    }
    socket.emit('server:snapshot', snapshot);

    // ── client:location:update ─────────────────────────────────────────────
    socket.on('client:location:update', async (payload) => {
      const validation = validateLocation(payload);

      if (!validation.valid) {
        socket.emit('server:error', { code: 'INVALID_LOCATION', message: validation.error });
        console.warn(`[Socket] Invalid location from ${user.name}:`, validation.error);
        return;
      }

      const { latitude, longitude } = validation;

      // Deduplication: skip if same coords published recently
      if (dedupe.isDuplicate(user.id, latitude, longitude)) {
        return;
      }
      dedupe.set(user.id, latitude, longitude);

      // Update local registry
      const info = activeUsers.get(user.id);
      if (info) {
        info.latitude = latitude;
        info.longitude = longitude;
        info.lastSeen = Date.now();
      }

      // Publish to Kafka — this is the ONLY write path.
      // The Kafka consumer above will broadcast back to all sockets.
      // Meanwhile database.processor.js (separate process, different consumer group)
      // reads the same events and handles persistence independently.
      try {
        await producer.send({
          topic: TOPICS.LOCATION_UPDATES,
          messages: [
            {
              // Key by userId so same-user events land on the same partition
              // (preserves ordering per user across partitions)
              key: user.id,
              value: JSON.stringify({
                userId: user.id,
                name: user.name,
                avatar: user.avatar,
                latitude,
                longitude,
                timestamp: Date.now(),
              }),
            },
          ],
        });
      } catch (err) {
        console.error('[Kafka Producer] Send failed:', err.message);
        socket.emit('server:error', { code: 'PUBLISH_FAILED', message: 'Could not publish location update.' });
      }
    });

    // ── Disconnect ─────────────────────────────────────────────────────────
    socket.on('disconnect', (reason) => {
      console.log(`[Socket] ${user.name} socket ${socket.id} disconnected: ${reason}`);

      const info = activeUsers.get(user.id);
      if (info) {
        info.socketIds.delete(socket.id);
        // Only mark user as left if ALL their sockets disconnected
        if (info.socketIds.size === 0) {
          activeUsers.delete(user.id);
          dedupe.delete(user.id);
          io.emit('server:user:left', { userId: user.id });
          console.log(`[Socket] ${user.name} fully disconnected (no remaining sockets)`);
        }
      }
    });
  });

  // ── Start Server ─────────────────────────────────────────────────────────
  server.listen(PORT, () => {
    console.log(`\n🌍 Live Location Tracker running at http://localhost:${PORT}`);
    console.log(`   Location update interval: ${LOCATION_UPDATE_INTERVAL}ms`);
    console.log(`   Stale user timeout:        ${STALE_TIMEOUT_MS}ms\n`);
  });

  // ── Graceful Shutdown ────────────────────────────────────────────────────
  const shutdown = async (signal) => {
    console.log(`\n[${signal}] Shutting down gracefully...`);
    clearInterval(staleInterval);
    await producer.disconnect();
    await socketConsumer.disconnect();
    server.close(() => {
      console.log('[Server] HTTP server closed.');
      process.exit(0);
    });
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

main().catch((err) => {
  console.error('[Fatal]', err);
  process.exit(1);
});

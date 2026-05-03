

import 'dotenv/config';
import { kafkaClient, TOPICS } from './kafka-client.js';

// ── In-memory location history simulation ─────────────────────────────────
// In production: replace with PostgreSQL / TimescaleDB / Cassandra writes
const locationHistory = new Map(); // userId → [{ lat, lng, ts }, ...]
const MAX_HISTORY_PER_USER = 1000;

let totalProcessed = 0;
let batchBuffer = [];
const BATCH_SIZE = 10;        // flush every N events
const BATCH_INTERVAL_MS = 3000; // or every 3 seconds, whichever comes first

function flushBatch() {
  if (batchBuffer.length === 0) return;

  const batch = batchBuffer.splice(0, batchBuffer.length);
  totalProcessed += batch.length;

  // Simulate a bulk INSERT
  console.log(`[DB Processor] 📝 Batch INSERT ${batch.length} location records (total: ${totalProcessed})`);

  for (const event of batch) {
    if (!locationHistory.has(event.userId)) {
      locationHistory.set(event.userId, []);
    }
    const history = locationHistory.get(event.userId);
    history.push({ lat: event.latitude, lng: event.longitude, ts: event.timestamp });

    // Keep memory bounded
    if (history.length > MAX_HISTORY_PER_USER) {
      history.splice(0, history.length - MAX_HISTORY_PER_USER);
    }
  }

  // Log summary stats
  console.log(`[DB Processor] 📊 Users with history: ${locationHistory.size}`);
}

// Periodic flush
setInterval(flushBatch, BATCH_INTERVAL_MS);

async function init() {
  const consumer = kafkaClient.consumer({
    groupId: 'database-processor',
    sessionTimeout: 30000,
    heartbeatInterval: 3000,
  });

  await consumer.connect();
  console.log('[DB Processor] Kafka consumer connected.');

  await consumer.subscribe({ topics: [TOPICS.LOCATION_UPDATES], fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, partition, message, heartbeat }) => {
      try {
        const raw = message.value.toString();
        const event = JSON.parse(raw);

        // Basic validation
        if (!event.userId || typeof event.latitude !== 'number' || typeof event.longitude !== 'number') {
          console.warn('[DB Processor] Skipping malformed event:', event);
          return;
        }

        batchBuffer.push(event);

        // Flush early if batch is full
        if (batchBuffer.length >= BATCH_SIZE) {
          flushBatch();
        }
      } catch (err) {
        console.error('[DB Processor] Error processing message:', err.message);
      }
      await heartbeat();
    },
  });

  console.log('[DB Processor] ✅ Listening for location events...');
  console.log('[DB Processor]    Consumer group: database-processor');
  console.log('[DB Processor]    Topic:', TOPICS.LOCATION_UPDATES);

  // Expose a simple stats CLI (Ctrl+C to exit)
  setInterval(() => {
    const userCount = locationHistory.size;
    if (userCount === 0) return;
    console.log('\n[DB Processor] ─── History Summary ───');
    for (const [userId, history] of locationHistory) {
      const last = history[history.length - 1];
      console.log(
        `  ${userId.slice(0, 12)}… → ${history.length} points, last: (${last.lat.toFixed(4)}, ${last.lng.toFixed(4)})`,
      );
    }
    console.log('─────────────────────────────────────\n');
  }, 15_000);

  const shutdown = async (signal) => {
    console.log(`\n[DB Processor] ${signal} — flushing and shutting down...`);
    flushBatch();
    await consumer.disconnect();
    process.exit(0);
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

init().catch((err) => {
  console.error('[DB Processor] Fatal error:', err);
  process.exit(1);
});

import { kafkaClient, TOPICS } from './kafka-client.js';

async function setup() {
  const admin = kafkaClient.admin();

  console.log('[Kafka Admin] Connecting...');
  await admin.connect();
  console.log('[Kafka Admin] Connected.');

  const existing = await admin.listTopics();
  console.log('[Kafka Admin] Existing topics:', existing);

  const topicsToCreate = [];

  if (!existing.includes(TOPICS.LOCATION_UPDATES)) {
    topicsToCreate.push({
      topic: TOPICS.LOCATION_UPDATES,
      // 2 partitions: one consumer group for socket broadcast,
      // another for DB persistence — each can read in parallel
      numPartitions: 2,
      replicationFactor: 1,
    });
  }

  if (topicsToCreate.length > 0) {
    await admin.createTopics({ topics: topicsToCreate });
    console.log('[Kafka Admin] Topics created:', topicsToCreate.map((t) => t.topic));
  } else {
    console.log('[Kafka Admin] All topics already exist, skipping creation.');
  }

  await admin.disconnect();
  console.log('[Kafka Admin] Disconnected. Setup complete.');
}

setup().catch((err) => {
  console.error('[Kafka Admin] Setup failed:', err);
  process.exit(1);
});

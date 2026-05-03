import { Kafka, logLevel } from 'kafkajs';
import 'dotenv/config';

export const kafkaClient = new Kafka({
  clientId: process.env.KAFKA_CLIENT_ID || 'live-location-tracker',
  brokers: (process.env.KAFKA_BROKER || 'localhost:9092').split(','),
  logLevel: logLevel.WARN,
  retry: {
    initialRetryTime: 300,
    retries: 10,
  },
});

export const TOPICS = {
  LOCATION_UPDATES: 'location-updates',
};

/**
 * location-validator.js
 *
 * Validates incoming location payloads before publishing to Kafka.
 * Prevents malformed / spoofed data from entering the event stream.
 */

const LAT_MIN = -90;
const LAT_MAX = 90;
const LNG_MIN = -180;
const LNG_MAX = 180;

/**
 * Validates a location payload.
 * @param {unknown} data
 * @returns {{ valid: true, latitude: number, longitude: number } | { valid: false, error: string }}
 */
export function validateLocation(data) {
  if (!data || typeof data !== 'object') {
    return { valid: false, error: 'Payload must be an object' };
  }

  const { latitude, longitude } = data;

  if (typeof latitude !== 'number' || typeof longitude !== 'number') {
    return { valid: false, error: 'latitude and longitude must be numbers' };
  }

  if (!isFinite(latitude) || !isFinite(longitude)) {
    return { valid: false, error: 'latitude and longitude must be finite numbers' };
  }

  if (latitude < LAT_MIN || latitude > LAT_MAX) {
    return { valid: false, error: `latitude must be between ${LAT_MIN} and ${LAT_MAX}` };
  }

  if (longitude < LNG_MIN || longitude > LNG_MAX) {
    return { valid: false, error: `longitude must be between ${LNG_MIN} and ${LNG_MAX}` };
  }

  return {
    valid: true,
    latitude: parseFloat(latitude.toFixed(7)),
    longitude: parseFloat(longitude.toFixed(7)),
  };
}

/**
 * Simple deduplication cache — avoids re-broadcasting identical positions
 * from the same user within a short time window.
 */
export class DedupeCache {
  constructor(ttlMs = 2000) {
    this.ttlMs = ttlMs;
    this.cache = new Map(); // userId → { lat, lng, ts }
  }

  /**
   * Returns true if this (userId, lat, lng) combo is a duplicate.
   */
  isDuplicate(userId, latitude, longitude) {
    const entry = this.cache.get(userId);
    if (!entry) return false;

    const now = Date.now();
    if (now - entry.ts > this.ttlMs) return false; // expired

    return entry.latitude === latitude && entry.longitude === longitude;
  }

  set(userId, latitude, longitude) {
    this.cache.set(userId, { latitude, longitude, ts: Date.now() });
  }

  delete(userId) {
    this.cache.delete(userId);
  }
}

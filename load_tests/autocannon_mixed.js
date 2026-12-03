#!/usr/bin/env node
/**
 * GeoStream — Mixed Workload Load Test
 *
 * Replicates the production traffic split described in the Phase 10 Locust suite:
 *   80%  event ingestion   POST /v1/events/batch
 *   15%  geofence queries  GET  /v1/geofences  (and /events if IDs provided)
 *    5%  analytics reads   GET  /v1/analytics/heatmap | traffic | processing-lag
 *
 * Uses autocannon's `requests` array with weighted round-robin distribution.
 *
 * Usage:
 *   node autocannon_mixed.js --duration 120 --connections 100 \
 *        --token <JWT> --device-id <UUID> [--geofence-ids <id1,id2>]
 */

'use strict';

const autocannon = require('autocannon');
const { v4: uuidv4 } = require('uuid');

const args = process.argv.slice(2);
function getArg(name, defaultVal) {
  const idx = args.indexOf(name);
  return idx !== -1 ? args[idx + 1] : defaultVal;
}

const BASE_URL       = process.env.GEOSTREAM_BASE_URL || 'http://localhost:8000';
const TOKEN          = getArg('--token', process.env.GEOSTREAM_TOKEN || '');
const DEVICE_ID      = getArg('--device-id', process.env.GEOSTREAM_DEVICE_ID || uuidv4());
const CONNECTIONS    = parseInt(getArg('--connections', '100'), 10);
const DURATION       = parseInt(getArg('--duration', '120'), 10);
const GEOFENCE_IDS_S = getArg('--geofence-ids', process.env.GEOSTREAM_GEOFENCE_IDS || '');

if (!TOKEN) {
  console.error('ERROR: Provide --token <JWT> or set GEOSTREAM_TOKEN env var');
  process.exit(1);
}

// ── Shared device pool ────────────────────────────────────────────────────────
const NUM_DEVICES = 5000;
const devicePool  = Array.from({ length: NUM_DEVICES }, () => uuidv4());

function randomFloat(min, max) { return min + Math.random() * (max - min); }

function makeBatchBody(size = 5) {
  const events = [];
  for (let i = 0; i < size; i++) {
    events.push({
      event_id: uuidv4(),
      device_id: devicePool[Math.floor(Math.random() * NUM_DEVICES)],
      latitude:  randomFloat(25.0, 49.0),
      longitude: randomFloat(-125.0, -66.0),
      speed:     randomFloat(0, 120),
      heading:   randomFloat(0, 360),
      event_timestamp: new Date().toISOString(),
    });
  }
  return JSON.stringify({ events });
}

const authHeaders = {
  'Authorization': `Bearer ${TOKEN}`,
  'Content-Type': 'application/json',
  'Accept': 'application/json',
};

const readHeaders = {
  'Authorization': `Bearer ${TOKEN}`,
  'Accept': 'application/json',
};

const START = '2024-01-01T00:00:00%2B00:00';
const END   = '2030-01-01T00:00:00%2B00:00';

// ── Build the weighted request list ──────────────────────────────────────────
// 20 requests per cycle = 80/15/5 split
const CYCLE = 20;

// 16 event batch requests (80%)
const eventRequests = Array.from({ length: 16 }, () => ({
  method: 'POST',
  path: '/v1/events/batch',
  headers: authHeaders,
  body: makeBatchBody(5),
}));

// 3 geofence requests (15%)
const geofenceIds = GEOFENCE_IDS_S.split(',').map(s => s.trim()).filter(Boolean);
const geofencePaths = ['/v1/geofences'];
geofenceIds.forEach(id => geofencePaths.push(`/v1/geofences/${id}/events`));
const geofenceRequests = Array.from({ length: 3 }, (_, i) => ({
  method: 'GET',
  path: geofencePaths[i % geofencePaths.length],
  headers: readHeaders,
}));

// 1 analytics request (5%)
const analyticsPaths = [
  `/v1/analytics/heatmap?start_time=${START}&end_time=${END}&resolution=7`,
  `/v1/analytics/traffic?start_time=${START}&end_time=${END}&min_lat=37.0&max_lat=38.0&min_lon=-123.0&max_lon=-122.0`,
  `/v1/analytics/processing-lag?start_time=${START}&end_time=${END}`,
];
let analyticsIdx = 0;
const analyticsRequests = Array.from({ length: 1 }, () => ({
  method: 'GET',
  path: analyticsPaths[analyticsIdx++ % analyticsPaths.length],
  headers: readHeaders,
}));

const requests = [...eventRequests, ...geofenceRequests, ...analyticsRequests];

console.log(`\n${'='.repeat(70)}`);
console.log(`  GeoStream Mixed Workload Load Test`);
console.log(`  Split: 80% events | 15% geofences | 5% analytics`);
console.log(`  Connections: ${CONNECTIONS}  |  Duration: ${DURATION}s`);
console.log(`  Devices in pool: ${NUM_DEVICES.toLocaleString()}`);
console.log(`${'='.repeat(70)}\n`);

const instance = autocannon({
  url: BASE_URL,
  connections: CONNECTIONS,
  duration: DURATION,
  requests,
}, onComplete);

autocannon.track(instance, { renderProgressBar: true, renderResultsTable: true });

function onComplete(err, result) {
  if (err) {
    console.error('Load test error:', err);
    process.exit(1);
  }

  const totalReqs  = result.requests.total;
  const evReqs     = Math.round(totalReqs * 0.80);
  const totalEvents = evReqs * 5; // batch size 5
  const errorRate   = ((result.errors / (totalReqs || 1)) * 100).toFixed(2);

  console.log('\n' + '─'.repeat(70));
  console.log('  GEOSTREAM MIXED LOAD TEST — SUMMARY');
  console.log('─'.repeat(70));
  console.log(`  Total requests:           ${totalReqs.toLocaleString()}`);
  console.log(`  Estimated events pushed:  ~${totalEvents.toLocaleString()}`);
  console.log(`  Requests / second:        ${result.requests.average.toFixed(1)}`);
  console.log(`  Latency p50 (ms):         ${result.latency.p50}`);
  console.log(`  Latency p95 (ms):         ${result.latency.p95}`);
  console.log(`  Latency p99 (ms):         ${result.latency.p99}`);
  console.log(`  Errors:                   ${result.errors} (${errorRate}%)`);
  console.log(`  Non-2xx responses:        ${result.non2xx}`);
  console.log('─'.repeat(70));

  console.log('\n  ACCEPTANCE GATE CHECK:');
  checkGate('p99 latency < 500ms', result.latency.p99 < 500, `${result.latency.p99}ms`);
  checkGate('p95 latency < 250ms', result.latency.p95 < 250, `${result.latency.p95}ms`);
  checkGate('error rate < 1%',     parseFloat(errorRate) < 1, `${errorRate}%`);
  console.log('');
}

function checkGate(label, passed, actual) {
  const icon = passed ? '✓ PASS' : '✗ FAIL';
  console.log(`  ${icon}  ${label}  [${actual}]`);
}

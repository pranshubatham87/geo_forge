#!/usr/bin/env node
/**
 * GeoStream — Event Ingestion Load Test
 *
 * Simulates N unique devices sending location events to POST /v1/events/batch.
 * Each request contains a batch of events with rotating device UUIDs.
 *
 * Usage:
 *   node autocannon_events.js --devices 1000 --duration 60 --token <JWT> --device-id <UUID>
 *
 * Required env vars (or pass via flags):
 *   GEOSTREAM_TOKEN    — Bearer JWT from POST /auth/login
 *   GEOSTREAM_BASE_URL — default: http://localhost:8000
 */

'use strict';

const autocannon = require('autocannon');
const { v4: uuidv4 } = require('uuid');

// ── CLI argument parsing ──────────────────────────────────────────────────────
const args = process.argv.slice(2);
function getArg(name, defaultVal) {
  const idx = args.indexOf(name);
  return idx !== -1 ? args[idx + 1] : defaultVal;
}

const BASE_URL    = process.env.GEOSTREAM_BASE_URL || 'http://localhost:8000';
const TOKEN       = getArg('--token', process.env.GEOSTREAM_TOKEN || '');
const DEVICE_ID   = getArg('--device-id', process.env.GEOSTREAM_DEVICE_ID || uuidv4());
const NUM_DEVICES = parseInt(getArg('--devices', '1000'), 10);
const DURATION    = parseInt(getArg('--duration', '60'), 10);
const CONNECTIONS = parseInt(getArg('--connections', String(Math.min(NUM_DEVICES, 200))), 10);
const BATCH_SIZE  = parseInt(getArg('--batch-size', '10'), 10);

if (!TOKEN) {
  console.error('ERROR: Provide --token <JWT> or set GEOSTREAM_TOKEN env var');
  process.exit(1);
}

// ── Device pool — pre-generate UUIDs to avoid per-request overhead ────────────
console.log(`Generating ${NUM_DEVICES} device UUIDs...`);
const devicePool = Array.from({ length: NUM_DEVICES }, () => uuidv4());

// Fixed bounding box: continental US
const LAT_MIN = 25.0, LAT_MAX = 49.0;
const LON_MIN = -125.0, LON_MAX = -66.0;

function randomFloat(min, max) {
  return min + Math.random() * (max - min);
}

function isoNow() {
  return new Date().toISOString();
}

// ── Build a batch payload ────────────────────────────────────────────────────
let requestIndex = 0;

function buildBatchPayload() {
  const events = [];
  for (let i = 0; i < BATCH_SIZE; i++) {
    const device = devicePool[(requestIndex * BATCH_SIZE + i) % devicePool.length];
    events.push({
      event_id: uuidv4(),
      device_id: device,
      latitude:  randomFloat(LAT_MIN, LAT_MAX),
      longitude: randomFloat(LON_MIN, LON_MAX),
      speed:     randomFloat(0, 120),
      heading:   randomFloat(0, 360),
      accuracy:  randomFloat(1, 20),
      event_timestamp: isoNow(),
    });
  }
  requestIndex++;
  return JSON.stringify({ events });
}

// Pre-build a rotating set of bodies so autocannon can send without blocking JS event loop
const NUM_PREBUILD = 1000;
console.log(`Pre-building ${NUM_PREBUILD} request bodies (batch_size=${BATCH_SIZE})...`);
const bodies = Array.from({ length: NUM_PREBUILD }, buildBatchPayload);
let bodyIdx = 0;

// ── Run the load test ─────────────────────────────────────────────────────────
console.log(`\n${'='.repeat(70)}`);
console.log(`  GeoStream Event Ingestion Load Test`);
console.log(`  Devices: ${NUM_DEVICES}  |  Batch size: ${BATCH_SIZE}  |  Duration: ${DURATION}s`);
console.log(`  Connections: ${CONNECTIONS}  |  Target: ${BASE_URL}/v1/events/batch`);
console.log(`${'='.repeat(70)}\n`);

const instance = autocannon({
  url: `${BASE_URL}/v1/events/batch`,
  connections: CONNECTIONS,
  duration: DURATION,
  method: 'POST',
  headers: {
    'Content-Type': 'application/json',
    'Authorization': `Bearer ${TOKEN}`,
  },
  setupClient(client) {
    client.on('response', (_statusCode, _resBytes, _responseTime) => {
      // Rotate body each request
      client.setBody(bodies[bodyIdx % bodies.length]);
      bodyIdx++;
    });
  },
  body: bodies[0],
}, onComplete);

autocannon.track(instance, { renderProgressBar: true, renderResultsTable: true });

function onComplete(err, result) {
  if (err) {
    console.error('Load test error:', err);
    process.exit(1);
  }

  const eventsPerReq = BATCH_SIZE;
  const totalRequests = result.requests.total;
  const totalEvents = totalRequests * eventsPerReq;
  const eventsPerSec = (totalEvents / DURATION).toFixed(0);
  const errorRate = ((result.errors / (totalRequests || 1)) * 100).toFixed(2);

  console.log('\n' + '─'.repeat(70));
  console.log('  GEOSTREAM EVENTS LOAD TEST — SUMMARY');
  console.log('─'.repeat(70));
  console.log(`  Devices simulated:        ${NUM_DEVICES.toLocaleString()}`);
  console.log(`  Total events ingested:    ${totalEvents.toLocaleString()}`);
  console.log(`  Events / second:          ${eventsPerSec}`);
  console.log(`  Requests / second:        ${result.requests.average.toFixed(1)}`);
  console.log(`  Latency p50 (ms):         ${result.latency.p50}`);
  console.log(`  Latency p95 (ms):         ${result.latency.p95}`);
  console.log(`  Latency p99 (ms):         ${result.latency.p99}`);
  console.log(`  Errors:                   ${result.errors} (${errorRate}%)`);
  console.log(`  Non-2xx responses:        ${result.non2xx}`);
  console.log('─'.repeat(70));

  // Phase 10 acceptance gates
  const p99 = result.latency.p99;
  const rps = result.requests.average;
  console.log('\n  ACCEPTANCE GATE CHECK:');
  checkGate('p99 latency < 500ms', p99 < 500, `${p99}ms`);
  checkGate('error rate < 1%', parseFloat(errorRate) < 1, `${errorRate}%`);
  if (NUM_DEVICES >= 100000) {
    checkGate('100k devices: events/s > 5000', parseInt(eventsPerSec) > 5000, `${eventsPerSec}/s`);
  } else if (NUM_DEVICES >= 10000) {
    checkGate('10k devices: events/s > 2000', parseInt(eventsPerSec) > 2000, `${eventsPerSec}/s`);
  } else {
    checkGate('1k devices: events/s > 500', parseInt(eventsPerSec) > 500, `${eventsPerSec}/s`);
  }
  console.log('');

  process.exit(result.errors > 0 || result.non2xx > totalRequests * 0.01 ? 1 : 0);
}

function checkGate(label, passed, actual) {
  const icon = passed ? '✓ PASS' : '✗ FAIL';
  console.log(`  ${icon}  ${label}  [${actual}]`);
}

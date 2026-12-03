#!/usr/bin/env node
/**
 * GeoStream — Geofence Query Load Test
 *
 * Hammers the geofence listing and events endpoints under concurrent read load.
 *   GET /v1/geofences
 *   GET /v1/geofences/:id/events  (uses GEOFENCE_IDS list from env or arg)
 *
 * Usage:
 *   node autocannon_geofences.js --connections 50 --duration 60 \
 *        --token <JWT> --geofence-ids <id1,id2,...>
 */

'use strict';

const autocannon = require('autocannon');

const args = process.argv.slice(2);
function getArg(name, defaultVal) {
  const idx = args.indexOf(name);
  return idx !== -1 ? args[idx + 1] : defaultVal;
}

const BASE_URL       = process.env.GEOSTREAM_BASE_URL || 'http://localhost:8000';
const TOKEN          = getArg('--token', process.env.GEOSTREAM_TOKEN || '');
const CONNECTIONS    = parseInt(getArg('--connections', '50'), 10);
const DURATION       = parseInt(getArg('--duration', '60'), 10);
const GEOFENCE_IDS_S = getArg('--geofence-ids', process.env.GEOSTREAM_GEOFENCE_IDS || '');

if (!TOKEN) {
  console.error('ERROR: Provide --token <JWT> or set GEOSTREAM_TOKEN env var');
  process.exit(1);
}

const headers = {
  'Authorization': `Bearer ${TOKEN}`,
  'Accept': 'application/json',
};

// Build request list
const requests = [{ method: 'GET', path: '/v1/geofences', headers }];
if (GEOFENCE_IDS_S) {
  for (const id of GEOFENCE_IDS_S.split(',').map(s => s.trim()).filter(Boolean)) {
    requests.push({ method: 'GET', path: `/v1/geofences/${id}/events`, headers });
  }
}
if (requests.length === 1) {
  console.warn(
    'NOTE: No --geofence-ids provided. Only testing GET /v1/geofences.\n' +
    '      Pass --geofence-ids <uuid1,uuid2,...> to also test /events endpoints.'
  );
}

console.log(`\n${'='.repeat(70)}`);
console.log(`  GeoStream Geofence Query Load Test`);
console.log(`  Connections: ${CONNECTIONS}  |  Duration: ${DURATION}s`);
console.log(`  Endpoints tested: ${requests.map(r => r.path).join(', ')}`);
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

  const errorRate = ((result.errors / (result.requests.total || 1)) * 100).toFixed(2);

  console.log('\n' + '─'.repeat(70));
  console.log('  GEOSTREAM GEOFENCE LOAD TEST — SUMMARY');
  console.log('─'.repeat(70));
  console.log(`  Total requests:           ${result.requests.total.toLocaleString()}`);
  console.log(`  Requests / second:        ${result.requests.average.toFixed(1)}`);
  console.log(`  Latency p50 (ms):         ${result.latency.p50}`);
  console.log(`  Latency p95 (ms):         ${result.latency.p95}`);
  console.log(`  Latency p99 (ms):         ${result.latency.p99}`);
  console.log(`  Errors:                   ${result.errors} (${errorRate}%)`);
  console.log(`  Non-2xx responses:        ${result.non2xx}`);
  console.log('─'.repeat(70));

  console.log('\n  ACCEPTANCE GATE CHECK:');
  checkGate('p99 latency < 500ms', result.latency.p99 < 500, `${result.latency.p99}ms`);
  checkGate('error rate < 1%', parseFloat(errorRate) < 1, `${errorRate}%`);
  console.log('');
}

function checkGate(label, passed, actual) {
  const icon = passed ? '✓ PASS' : '✗ FAIL';
  console.log(`  ${icon}  ${label}  [${actual}]`);
}

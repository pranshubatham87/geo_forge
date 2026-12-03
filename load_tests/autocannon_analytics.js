#!/usr/bin/env node
/**
 * GeoStream — Analytics Query Load Test
 *
 * Hammers the three analytics endpoints under concurrent read load:
 *   GET /v1/analytics/heatmap
 *   GET /v1/analytics/traffic
 *   GET /v1/analytics/processing-lag
 *
 * Usage:
 *   node autocannon_analytics.js --connections 50 --duration 60 --token <JWT>
 */

'use strict';

const autocannon = require('autocannon');

const args = process.argv.slice(2);
function getArg(name, defaultVal) {
  const idx = args.indexOf(name);
  return idx !== -1 ? args[idx + 1] : defaultVal;
}

const BASE_URL    = process.env.GEOSTREAM_BASE_URL || 'http://localhost:8000';
const TOKEN       = getArg('--token', process.env.GEOSTREAM_TOKEN || '');
const CONNECTIONS = parseInt(getArg('--connections', '50'), 10);
const DURATION    = parseInt(getArg('--duration', '60'), 10);

if (!TOKEN) {
  console.error('ERROR: Provide --token <JWT> or set GEOSTREAM_TOKEN env var');
  process.exit(1);
}

const START = '2024-01-01T00:00:00%2B00:00';
const END   = '2030-01-01T00:00:00%2B00:00';

const ENDPOINTS = [
  `/v1/analytics/heatmap?start_time=${START}&end_time=${END}&resolution=7`,
  `/v1/analytics/heatmap?start_time=${START}&end_time=${END}&resolution=9`,
  `/v1/analytics/traffic?start_time=${START}&end_time=${END}&min_lat=37.0&max_lat=38.0&min_lon=-123.0&max_lon=-122.0`,
  `/v1/analytics/processing-lag?start_time=${START}&end_time=${END}`,
];

const headers = {
  'Authorization': `Bearer ${TOKEN}`,
  'Accept': 'application/json',
};

console.log(`\n${'='.repeat(70)}`);
console.log(`  GeoStream Analytics Query Load Test`);
console.log(`  Connections: ${CONNECTIONS}  |  Duration: ${DURATION}s`);
console.log(`  Rotating across ${ENDPOINTS.length} endpoints`);
console.log(`${'='.repeat(70)}\n`);

let epIdx = 0;

const instance = autocannon({
  url: BASE_URL,
  connections: CONNECTIONS,
  duration: DURATION,
  method: 'GET',
  headers,
  setupClient(client) {
    // Rotate endpoint on every response
    function nextPath() {
      const path = ENDPOINTS[epIdx % ENDPOINTS.length];
      epIdx++;
      return path;
    }
    client.setHeadersAndBody(headers, null);
    // Override request path per connection cycle
    client.on('response', () => {
      client.setHeadersAndBody(
        { ...headers, ':path': nextPath() },
        null
      );
    });
  },
  requests: ENDPOINTS.map((path) => ({
    method: 'GET',
    path,
    headers,
  })),
}, onComplete);

autocannon.track(instance, { renderProgressBar: true, renderResultsTable: true });

function onComplete(err, result) {
  if (err) {
    console.error('Load test error:', err);
    process.exit(1);
  }

  const errorRate = ((result.errors / (result.requests.total || 1)) * 100).toFixed(2);

  console.log('\n' + '─'.repeat(70));
  console.log('  GEOSTREAM ANALYTICS LOAD TEST — SUMMARY');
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
  checkGate('p99 analytics latency < 1000ms', result.latency.p99 < 1000, `${result.latency.p99}ms`);
  checkGate('error rate < 1%', parseFloat(errorRate) < 1, `${errorRate}%`);
  console.log('');
}

function checkGate(label, passed, actual) {
  const icon = passed ? '✓ PASS' : '✗ FAIL';
  console.log(`  ${icon}  ${label}  [${actual}]`);
}

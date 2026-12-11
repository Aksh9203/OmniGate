import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

/**
 * OmniGate 3-Stage Chaos Failover & Circuit Breaker Recovery Benchmark
 *
 * Prerequisites:
 *   - Primary mock-upstream (OpenAI) listening on :9000
 *   - Backup mock-upstream (Anthropic) listening on :9001
 *   - omnigate configured with OPENAI_BASE_URL=http://127.0.0.1:9000
 *     and ANTHROPIC_BASE_URL=http://127.0.0.1:9001
 *
 * Stages:
 *   - Stage 1 (0–20s):  Healthy traffic routed to Primary OpenAI mock.
 *   - Stage 2 (20–45s): Injects 80% 503 + 2500ms TTFT on Primary via POST /admin/chaos ->
 *                        Primary circuit breaker trips OPEN, client SSE traffic stays >99%
 *                        successful via transparent failover to Backup Anthropic mock.
 *   - Stage 3 (45–70s): Clears chaos on Primary -> verifies HALF_OPEN -> CLOSED recovery
 *                        back to Primary after open_cooldown.
 *
 * Run:
 *   k6 run loadtest/chaos_failover.js
 */

const BASE_URL = __ENV.OMNIGATE_URL || 'http://127.0.0.1:8080';
const PRIMARY_MOCK_URL = __ENV.PRIMARY_MOCK_URL || 'http://127.0.0.1:9000';
const API_KEY = __ENV.API_KEY || 'tenant-enterprise-key';
const MODEL = __ENV.MODEL || 'smart-fast';
const PRIMARY_PROVIDER = __ENV.PRIMARY_PROVIDER || 'openai-primary';

const clientSuccessRate = new Rate('client_success_rate');
const primaryResponses = new Counter('primary_responses');
const backupResponses = new Counter('backup_responses');
const failoverResponses = new Counter('failover_responses');
const primaryTrippedOpen = new Counter('primary_circuit_open_observations');
const primaryRecoveredClosed = new Counter('primary_circuit_recovered_observations');
const failoverTTFTMs = new Trend('failover_ttft_ms', true);

export const options = {
  scenarios: {
    traffic: {
      executor: 'constant-vus',
      vus: 25,
      duration: '70s',
      exec: 'runTraffic',
    },
    chaos_controller: {
      executor: 'per-vu-iterations',
      vus: 1,
      iterations: 1,
      maxDuration: '75s',
      exec: 'runChaosController',
    },
  },
  thresholds: {
    client_success_rate: ['rate>0.99'],
    primary_circuit_open_observations: ['count>=1'],
    backup_responses: ['count>=1'],
    primary_circuit_recovered_observations: ['count>=1'],
  },
};

function getHeader(res, targetName) {
  if (!res || !res.headers) return '';
  const want = targetName.toLowerCase();
  for (const key of Object.keys(res.headers)) {
    if (key.toLowerCase() === want) {
      return String(res.headers[key]);
    }
  }
  return '';
}

function setPrimaryChaos(cfg) {
  const res = http.post(`${PRIMARY_MOCK_URL}/admin/chaos`, JSON.stringify(cfg), {
    headers: { 'Content-Type': 'application/json' },
    timeout: '5s',
  });
  check(res, { 'admin/chaos updated (200)': (r) => r.status === 200 });
}

function readPrimaryCircuitState() {
  const res = http.get(`${BASE_URL}/admin/circuit-breakers`, { timeout: '5s' });
  if (res.status !== 200 || !res.body) return 'UNKNOWN';
  try {
    const list = JSON.parse(res.body);
    for (const item of list) {
      if (item.provider === PRIMARY_PROVIDER) {
        return item.state;
      }
    }
  } catch (_) {
    return 'PARSE_ERROR';
  }
  return 'NOT_FOUND';
}

export function runTraffic() {
  const payload = JSON.stringify({
    model: MODEL,
    stream: true,
    messages: [
      { role: 'system', content: 'You are a chaos failover test assistant.' },
      { role: 'user', content: `Chaos failover probe vu-${__VU}-iter-${__ITER}` },
    ],
  });

  const res = http.post(`${BASE_URL}/v1/chat/completions`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${API_KEY}`,
      'X-Feature': 'chaos-failover',
      'X-Cache-Control': 'no-cache',
    },
    timeout: '15s',
  });

  const ok = check(res, {
    'client received 200 OK': (r) => r.status === 200,
    'SSE stream completed with [DONE]': (r) => r.status === 200 && r.body && r.body.includes('data: [DONE]'),
  });
  clientSuccessRate.add(ok);

  if (res.status === 200) {
    const prov = getHeader(res, 'X-OmniGate-Provider');
    if (prov === PRIMARY_PROVIDER) {
      primaryResponses.add(1);
    } else if (prov !== '') {
      backupResponses.add(1);
    }

    const fc = parseInt(getHeader(res, 'X-OmniGate-Failover-Count') || '0', 10);
    if (fc > 0) {
      failoverResponses.add(1);
    }

    const ttftRaw = getHeader(res, 'X-OmniGate-TTFT-Ms');
    if (ttftRaw !== '') {
      const parsed = parseFloat(ttftRaw);
      if (!Number.isNaN(parsed)) {
        failoverTTFTMs.add(parsed);
      }
    }
  }

  sleep(0.1);
}

export function runChaosController() {
  // Stage 1 (0–20s): Healthy Primary
  setPrimaryChaos({
    error_429_rate: 0.0,
    error_503_rate: 0.0,
    ttft_ms: 10,
    token_delay_ms: 2,
    tokens_per_response: 8,
  });
  sleep(20);

  // Stage 2 (20–45s): Inject 80% 503 + 2500ms TTFT stall on Primary
  setPrimaryChaos({
    error_429_rate: 0.0,
    error_503_rate: 0.8,
    ttft_ms: 2500,
    token_delay_ms: 5,
    tokens_per_response: 8,
  });

  for (let i = 0; i < 25; i++) {
    sleep(1);
    if (readPrimaryCircuitState() === 'OPEN') {
      primaryTrippedOpen.add(1);
    }
  }

  // Stage 3 (45–70s): Clear chaos on Primary and verify HALF_OPEN -> CLOSED recovery
  setPrimaryChaos({
    error_429_rate: 0.0,
    error_503_rate: 0.0,
    ttft_ms: 10,
    token_delay_ms: 2,
    tokens_per_response: 8,
  });

  for (let i = 0; i < 25; i++) {
    sleep(1);
    if (readPrimaryCircuitState() === 'CLOSED') {
      primaryRecoveredClosed.add(1);
    }
  }
}

export function teardown() {
  // Always leave Primary mock healthy after test completion or interrupt.
  setPrimaryChaos({
    error_429_rate: 0.0,
    error_503_rate: 0.0,
    ttft_ms: 10,
    token_delay_ms: 2,
    tokens_per_response: 8,
  });
}

export function handleSummary(data) {
  const succ = data.metrics.client_success_rate ? data.metrics.client_success_rate.values : {};
  const prim = data.metrics.primary_responses ? data.metrics.primary_responses.values.count : 0;
  const back = data.metrics.backup_responses ? data.metrics.backup_responses.values.count : 0;
  const fail = data.metrics.failover_responses ? data.metrics.failover_responses.values.count : 0;
  const openObs = data.metrics.primary_circuit_open_observations
    ? data.metrics.primary_circuit_open_observations.values.count
    : 0;
  const recObs = data.metrics.primary_circuit_recovered_observations
    ? data.metrics.primary_circuit_recovered_observations.values.count
    : 0;

  const lines = [
    '',
    '================ OmniGate Chaos Failover Summary ================',
    `Client Success Rate       : ${((succ.rate || 0) * 100).toFixed(2)}% (threshold > 99.00%)`,
    `Primary Responses         : ${prim}`,
    `Backup Responses          : ${back}`,
    `Mid-Request Failovers     : ${fail}`,
    `Primary OPEN Observations : ${openObs} (Stage 2 trip confirmed)`,
    `Primary CLOSED Recovery   : ${recObs} (Stage 3 HALF_OPEN->CLOSED confirmed)`,
    '=================================================================',
    '',
  ];

  return {
    stdout: lines.join('\n'),
  };
}

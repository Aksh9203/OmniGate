import http from 'k6/http';
import { check } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

/**
 * OmniGate Concurrent Rate-Limit Burst Accuracy Test
 *
 * Hammers a single tenant key from 50 simultaneous VUs (200 total rapid requests)
 * against a low-RPM tenant (default: tenant-free-key, rpm_limit=60 in configs/gateway.yaml)
 * to verify atomic Redis Lua RPM/TPM enforcement, accurate 429 + Retry-After + X-RateLimit-*
 * headers, and zero 5xx gateway degradation.
 *
 * Run:
 *   k6 run loadtest/ratelimit_burst.js
 *   API_KEY=tenant-free-key EXPECTED_RPM=60 k6 run loadtest/ratelimit_burst.js
 */

const BASE_URL = __ENV.OMNIGATE_URL || 'http://127.0.0.1:8080';
const API_KEY = __ENV.API_KEY || 'tenant-free-key';
const MODEL = __ENV.MODEL || 'smart-fast';
const EXPECTED_RPM = parseInt(__ENV.EXPECTED_RPM || '60', 10);

const allowedResponses = new Counter('ratelimit_allowed_200');
const rejectedResponses = new Counter('ratelimit_rejected_429');
const serverErrors = new Counter('ratelimit_server_errors_5xx');
const headerCompliance = new Rate('ratelimit_header_compliance');
const burstLatencyMs = new Trend('ratelimit_burst_latency_ms', true);

export const options = {
  scenarios: {
    concurrent_burst: {
      executor: 'per-vu-iterations',
      vus: 50,
      iterations: 4, // 200 concurrent burst requests against a single tenant key
      maxDuration: '30s',
    },
  },
  thresholds: {
    ratelimit_server_errors_5xx: ['count==0'],
    ratelimit_rejected_429: ['count>=1'],
    ratelimit_header_compliance: ['rate==1'],
    // Allow small smooth-refill headroom across a few seconds of burst execution
    ratelimit_allowed_200: [`count<=${EXPECTED_RPM + 15}`],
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

export default function () {
  const payload = JSON.stringify({
    model: MODEL,
    stream: false,
    max_tokens: 32,
    messages: [
      { role: 'user', content: `Burst test vu-${__VU}-iter-${__ITER}` },
    ],
  });

  const res = http.post(`${BASE_URL}/v1/chat/completions`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${API_KEY}`,
      'X-Feature': 'ratelimit-burst',
      'X-Cache-Control': 'no-cache',
    },
    timeout: '10s',
  });

  burstLatencyMs.add(res.timings.duration);

  const hasRateHeaders =
    getHeader(res, 'X-RateLimit-Limit-Requests') !== '' &&
    getHeader(res, 'X-RateLimit-Remaining-Requests') !== '' &&
    getHeader(res, 'X-RateLimit-Remaining-Tokens') !== '';

  if (res.status === 200) {
    allowedResponses.add(1);
    headerCompliance.add(hasRateHeaders);
    check(res, {
      '200 includes X-RateLimit-* headers': () => hasRateHeaders,
    });
  } else if (res.status === 429) {
    rejectedResponses.add(1);
    const hasRetryAfter = parseInt(getHeader(res, 'Retry-After') || '0', 10) >= 1;
    const isOpenAIError = Boolean(res.body && res.body.includes('rate_limit_exceeded'));
    const compliant = hasRateHeaders && hasRetryAfter && isOpenAIError;
    headerCompliance.add(compliant);
    check(res, {
      '429 includes Retry-After >= 1': () => hasRetryAfter,
      '429 includes X-RateLimit-* headers': () => hasRateHeaders,
      '429 returns OpenAI rate_limit_exceeded JSON': () => isOpenAIError,
    });
  } else {
    serverErrors.add(1);
    headerCompliance.add(false);
  }
}

export function handleSummary(data) {
  const ok = data.metrics.ratelimit_allowed_200 ? data.metrics.ratelimit_allowed_200.values.count : 0;
  const lim = data.metrics.ratelimit_rejected_429 ? data.metrics.ratelimit_rejected_429.values.count : 0;
  const s5xx = data.metrics.ratelimit_server_errors_5xx ? data.metrics.ratelimit_server_errors_5xx.values.count : 0;
  const lat = data.metrics.ratelimit_burst_latency_ms ? data.metrics.ratelimit_burst_latency_ms.values : {};
  const comp = data.metrics.ratelimit_header_compliance ? data.metrics.ratelimit_header_compliance.values.rate : 0;

  const fmt = (v, d = 2) => (typeof v === 'number' ? v.toFixed(d) : 'n/a');

  const lines = [
    '',
    '================ OmniGate Rate-Limit Burst Summary ================',
    `Configured Tenant RPM     : ${EXPECTED_RPM}`,
    `Allowed (HTTP 200)        : ${ok}`,
    `Rejected (HTTP 429)       : ${lim}`,
    `Server Errors (HTTP 5xx)  : ${s5xx} (threshold == 0)`,
    `Header Compliance         : ${fmt(comp * 100, 1)}% (X-RateLimit-* + Retry-After)`,
    `Burst Latency (ms)        : p50=${fmt(lat.med)}  p95=${fmt(lat['p(95)'])}  p99=${fmt(lat['p(99)'])}`,
    '===================================================================',
    '',
  ];

  return {
    stdout: lines.join('\n'),
  };
}

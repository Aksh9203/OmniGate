import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

/**
 * OmniGate Steady Load & Proxy Overhead Benchmark
 *
 * Ramps 20 -> 100 -> 200 VUs against POST /v1/chat/completions with a realistic mix of:
 *   - 50% streaming SSE (`stream: true`) and 50% non-streaming JSON (`stream: false`)
 *   - 30% repeated/paraphrased prompts (exercising L1 Redis exact + L2 pgvector semantic cache)
 *   - 70% unique prompts (exercising upstream routing, SSE translation & async FinOps metering)
 *
 * Run against local mock-upstream + omnigate:
 *   k6 run loadtest/steady_load.js
 *   OMNIGATE_URL=http://127.0.0.1:8080 API_KEY=tenant-enterprise-key k6 run loadtest/steady_load.js
 */

const BASE_URL = __ENV.OMNIGATE_URL || 'http://127.0.0.1:8080';
const API_KEY = __ENV.API_KEY || 'tenant-enterprise-key';
const MODEL = __ENV.MODEL || 'smart-fast';

const proxyOverheadMs = new Trend('omnigate_proxy_overhead_ms', true);
const ttftMs = new Trend('omnigate_ttft_ms', true);
const cacheHitRate = new Rate('omnigate_cache_hit_rate');
const errorRate = new Rate('omnigate_error_rate');
const streamRequests = new Counter('omnigate_stream_requests');
const jsonRequests = new Counter('omnigate_json_requests');

const CACHED_PROMPTS = [
  'How do I reset my account password?',
  'Please tell me how to reset my account password',
  'How do I update my billing credit card?',
  'Where can I download my monthly invoice PDF?',
  'What is the refund policy for annual subscriptions?',
  'How do I enable two-factor authentication on my account?',
  'Can I transfer my workspace ownership to another admin?',
  'How do I generate a new API access token?',
  'What are the enterprise rate limits for chat completions?',
  'How do I configure webhook notifications for order events?',
];

export const options = {
  stages: [
    { duration: '15s', target: 20 },
    { duration: '25s', target: 100 },
    { duration: '30s', target: 200 },
    { duration: '10s', target: 0 },
  ],
  thresholds: {
    omnigate_proxy_overhead_ms: ['p(95)<15'],
    omnigate_error_rate: ['rate<0.001'],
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
  const isCachedCandidate = Math.random() < 0.30;
  const isStream = Math.random() < 0.50;

  const prompt = isCachedCandidate
    ? CACHED_PROMPTS[Math.floor(Math.random() * CACHED_PROMPTS.length)]
    : `Explain distributed systems topic vu-${__VU}-iter-${__ITER}-${Math.floor(Math.random() * 1e9)}`;

  const payload = JSON.stringify({
    model: MODEL,
    stream: isStream,
    temperature: 0.1,
    messages: [
      { role: 'system', content: 'You are a concise OmniGate benchmark assistant.' },
      { role: 'user', content: prompt },
    ],
  });

  const headers = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${API_KEY}`,
    'X-Feature': isCachedCandidate ? 'support-faq' : 'checkout-assistant',
    'X-Cache-Mode': 'semantic',
  };

  if (isStream) {
    streamRequests.add(1);
  } else {
    jsonRequests.add(1);
  }

  const res = http.post(`${BASE_URL}/v1/chat/completions`, payload, {
    headers,
    timeout: '15s',
  });

  const ok = check(res, {
    'status is 200': (r) => r.status === 200,
    'valid payload': (r) => {
      if (r.status !== 200 || !r.body) return false;
      if (isStream) {
        return r.body.includes('data: [DONE]');
      }
      return r.body.includes('"choices"');
    },
  });

  errorRate.add(!ok);

  if (res.status === 200) {
    const cacheStatus = getHeader(res, 'X-OmniGate-Cache');
    cacheHitRate.add(cacheStatus === 'HIT-L1' || cacheStatus === 'HIT-L2');

    const overheadRaw = getHeader(res, 'X-OmniGate-Proxy-Overhead-Ms');
    if (overheadRaw !== '') {
      const parsed = parseFloat(overheadRaw);
      if (!Number.isNaN(parsed)) {
        proxyOverheadMs.add(parsed);
      }
    } else {
      proxyOverheadMs.add(res.timings.waiting);
    }

    const ttftRaw = getHeader(res, 'X-OmniGate-TTFT-Ms');
    if (ttftRaw !== '') {
      const parsed = parseFloat(ttftRaw);
      if (!Number.isNaN(parsed)) {
        ttftMs.add(parsed);
      }
    } else {
      ttftMs.add(res.timings.waiting);
    }
  }

  sleep(0.05);
}

export function handleSummary(data) {
  const reqs = data.metrics.http_reqs ? data.metrics.http_reqs.values : {};
  const oh = data.metrics.omnigate_proxy_overhead_ms ? data.metrics.omnigate_proxy_overhead_ms.values : {};
  const ttft = data.metrics.omnigate_ttft_ms ? data.metrics.omnigate_ttft_ms.values : {};
  const hit = data.metrics.omnigate_cache_hit_rate ? data.metrics.omnigate_cache_hit_rate.values : {};
  const err = data.metrics.omnigate_error_rate ? data.metrics.omnigate_error_rate.values : {};

  const fmt = (v, digits = 2) => (typeof v === 'number' ? v.toFixed(digits) : 'n/a');

  const lines = [
    '',
    '================ OmniGate Steady Load Summary ================',
    `Total Requests       : ${reqs.count || 0} (${fmt(reqs.rate)} req/s)`,
    `Error Rate           : ${fmt((err.rate || 0) * 100, 3)}% (threshold < 0.100%)`,
    `Cache Hit Ratio      : ${fmt((hit.rate || 0) * 100, 2)}%`,
    `Proxy Overhead (ms)  : p50=${fmt(oh.med)}  p95=${fmt(oh['p(95)'])}  p99=${fmt(oh['p(99)'])} (threshold p95 < 15ms)`,
    `Upstream TTFT (ms)   : p50=${fmt(ttft.med)}  p95=${fmt(ttft['p(95)'])}  p99=${fmt(ttft['p(99)'])}`,
    '==============================================================',
    '',
  ];

  return {
    stdout: lines.join('\n'),
  };
}

import http from 'k6/http';
import { check } from 'k6';

const targetUrl = __ENV.TARGET_URL || 'http://localhost:8086';
const vus = Number(__ENV.K6_VUS || 2000);
const duration = __ENV.K6_DURATION || '1m';
const hash = __ENV.K6_HASH || '098f6bcd4621d373cade4e832627b4f6';
const maxLength = Number(__ENV.K6_MAX_LENGTH || 4);

export const options = {
  scenarios: {
    crackhash_manager_load: {
      executor: 'constant-vus',
      vus,
      duration,
      gracefulStop: '10s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
  },
};

export default function () {
  const payload = JSON.stringify({ hash, maxLength });
  const res = http.post(`${targetUrl}/api/hash/crack`, payload, {
    headers: { 'Content-Type': 'application/json' },
    timeout: '15s',
  });
  
  let hasId = false;
  try {
    const body = res.json();
    hasId = res.status === 200 && body && body.requestId;
  } catch (e) { hasId = false; }

  console.log(`METRIC: LATENCY=${res.timings.duration} STATUS=${res.status} HAS_ID=${hasId ? 1 : 0} ERR=${res.error || 'none'}`);

  check(res, {
    'has requestId': (r) => hasId,
  });
}

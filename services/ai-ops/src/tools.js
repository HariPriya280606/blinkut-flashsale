const fs = require('fs');
const path = require('path');
const { envString, fetchWithTimeout } = require('@blinkut/shared');

const PROMETHEUS_URL = envString('PROMETHEUS_URL', 'http://localhost:9090');
const LOG_FILE_DIR = envString('LOG_FILE_DIR', '/var/log/blinkut');
const INVENTORY_URL = envString('INVENTORY_SERVICE_URL', 'http://localhost:3002');
const CHECKOUT_URL = envString('CHECKOUT_SERVICE_URL', 'http://localhost:3003');
const PAYMENT_URL = envString('PAYMENT_SERVICE_URL', 'http://localhost:3004');
const CATALOG_URL = envString('CATALOG_SERVICE_URL', 'http://localhost:3001');
const GATEWAY_URL = envString('API_GATEWAY_URL', 'http://localhost:3000');
const NOTIFICATION_URL = envString('NOTIFICATION_WORKER_URL', 'http://localhost:3005');
const INTERNAL_API_KEY = envString('INTERNAL_API_KEY', 'blinkut_internal_service_key_2026');

const SERVICES = [
  { name: 'api-gateway', url: GATEWAY_URL },
  { name: 'catalog-service', url: CATALOG_URL },
  { name: 'inventory-service', url: INVENTORY_URL },
  { name: 'checkout-service', url: CHECKOUT_URL },
  { name: 'payment-service', url: PAYMENT_URL },
  { name: 'notification-worker', url: NOTIFICATION_URL },
];

async function queryPrometheus(promql) {
  try {
    const url = `${PROMETHEUS_URL}/api/v1/query?query=${encodeURIComponent(promql)}`;
    const resp = await fetchWithTimeout(url, {}, 4000);
    if (!resp.ok) {
      return { ok: false, error: `Prometheus returned HTTP ${resp.status}`, query: promql };
    }
    const json = await resp.json();
    return { ok: true, query: promql, result: json.data?.result || [] };
  } catch (err) {
    return { ok: false, error: err.message, query: promql };
  }
}

async function queryPrometheusRange(promql, startIso, endIso, step = '15s') {
  try {
    const params = new URLSearchParams({
      query: promql,
      start: String(Math.floor(new Date(startIso).getTime() / 1000)),
      end: String(Math.floor(new Date(endIso).getTime() / 1000)),
      step,
    });
    const resp = await fetchWithTimeout(`${PROMETHEUS_URL}/api/v1/query_range?${params}`, {}, 5000);
    if (!resp.ok) return { ok: false, error: `Prometheus returned HTTP ${resp.status}` };
    const json = await resp.json();
    return { ok: true, query: promql, result: json.data?.result || [] };
  } catch (err) {
    return { ok: false, error: err.message };
  }
}

function searchLogs({ service, level, query, correlation_id, limit = 100 } = {}) {
  const results = [];
  if (!LOG_FILE_DIR || !fs.existsSync(LOG_FILE_DIR)) {
    return {
      ok: false,
      log_dir: LOG_FILE_DIR,
      message: 'Log directory not found. Ensure services run with LOG_FILE_DIR mounted.',
      entries: [],
    };
  }

  const files = fs
    .readdirSync(LOG_FILE_DIR)
    .filter((f) => f.endsWith('.jsonl'))
    .filter((f) => !service || f.startsWith(service));

  const queryLower = query ? String(query).toLowerCase() : null;

  for (const file of files) {
    const fullPath = path.join(LOG_FILE_DIR, file);
    let content = '';
    try {
      content = fs.readFileSync(fullPath, 'utf8');
    } catch {
      continue;
    }
    const lines = content.split('\n').filter(Boolean);
    // Read newest lines first
    for (let i = lines.length - 1; i >= 0 && results.length < limit * 2; i--) {
      try {
        const entry = JSON.parse(lines[i]);
        if (level && String(entry.level).toLowerCase() !== String(level).toLowerCase()) continue;
        if (correlation_id && entry.correlation_id !== correlation_id) continue;
        if (queryLower && !JSON.stringify(entry).toLowerCase().includes(queryLower)) continue;
        results.push(entry);
      } catch {
        // skip malformed lines
      }
    }
  }

  results.sort((a, b) => String(b.time || '').localeCompare(String(a.time || '')));
  return {
    ok: true,
    count: Math.min(results.length, limit),
    entries: results.slice(0, limit),
  };
}

async function getServiceHealth() {
  const checks = await Promise.all(
    SERVICES.map(async (svc) => {
      try {
        const resp = await fetchWithTimeout(`${svc.url}/health`, {}, 2500);
        return { service: svc.name, healthy: resp.ok, status_code: resp.status };
      } catch (err) {
        return { service: svc.name, healthy: false, error: err.message };
      }
    })
  );
  return { checked_at: new Date().toISOString(), services: checks };
}

async function checkOversellInvariant() {
  try {
    const resp = await fetchWithTimeout(
      `${INVENTORY_URL}/internal/audit/oversell`,
      { headers: { 'x-internal-api-key': INTERNAL_API_KEY } },
      4000
    );
    if (!resp.ok) return { ok: false, error: `Inventory audit returned HTTP ${resp.status}` };
    return { ok: true, ...(await resp.json()) };
  } catch (err) {
    return { ok: false, error: err.message };
  }
}

async function getOutboxStatus() {
  const targets = [
    { name: 'inventory-service', url: `${INVENTORY_URL}/internal/outbox/status` },
    { name: 'checkout-service', url: `${CHECKOUT_URL}/internal/outbox/status` },
    { name: 'payment-service', url: `${PAYMENT_URL}/internal/outbox/status` },
  ];
  const results = await Promise.all(
    targets.map(async (t) => {
      try {
        const resp = await fetchWithTimeout(t.url, { headers: { 'x-internal-api-key': INTERNAL_API_KEY } }, 3000);
        return resp.ok ? await resp.json() : { service: t.name, error: `HTTP ${resp.status}` };
      } catch (err) {
        return { service: t.name, error: err.message };
      }
    })
  );
  return { checked_at: new Date().toISOString(), services: results };
}

async function analyzeIncident(question) {
  const [
    health,
    oversell,
    outbox,
    errRateProm,
    loadShedProm,
    p95Prom,
    checkoutProm,
    paymentProm,
  ] = await Promise.all([
    getServiceHealth(),
    checkOversellInvariant(),
    getOutboxStatus(),
    queryPrometheus('sum by (service, status_code) (rate(http_requests_total{status_code=~"[45].."}[5m]))'),
    queryPrometheus('sum by (reason) (rate(gateway_load_shed_total[5m]))'),
    queryPrometheus('histogram_quantile(0.95, sum by (le, service) (rate(http_request_duration_seconds_bucket[5m])))'),
    queryPrometheus('sum by (outcome) (checkout_orders_total)'),
    queryPrometheus('sum by (outcome) (payments_processed_total)'),
  ]);

  const errorLogs = searchLogs({ level: 'error', limit: 30 });
  const warnLogs = searchLogs({ level: 'warn', limit: 30 });

  // Group real error reasons from logs
  const errorCountsByService = {};
  const topErrorMessages = {};
  for (const entry of errorLogs.entries || []) {
    const svc = entry.service || 'unknown';
    errorCountsByService[svc] = (errorCountsByService[svc] || 0) + 1;
    const msg = entry.err || entry.msg || 'unknown_error';
    const key = `${svc}: ${msg}`;
    topErrorMessages[key] = (topErrorMessages[key] || 0) + 1;
  }

  const unhealthyServices = health.services.filter((s) => !s.healthy).map((s) => s.service);
  const findings = [];

  if (unhealthyServices.length > 0) {
    findings.push(`Unhealthy services detected: ${unhealthyServices.join(', ')}.`);
  }
  if (oversell.ok) {
    if (oversell.zero_oversell_verified) {
      findings.push(
        `Zero-oversell invariant verified: 0 negative/oversold SKUs across ${oversell.total_skus} SKUs (${oversell.total_sold_units} sold, ${oversell.total_reserved_units} reserved, ${oversell.total_available_units} available).`
      );
    } else {
      findings.push(
        `ALERT: Inventory invariant violation detected! negative_stock_count=${oversell.negative_stock_count}, oversold_sku_count=${oversell.oversold_sku_count}.`
      );
    }
  }
  if (Object.keys(errorCountsByService).length > 0) {
    const sorted = Object.entries(topErrorMessages).sort((a, b) => b[1] - a[1]).slice(0, 5);
    findings.push(`Observed error log counts by service: ${JSON.stringify(errorCountsByService)}. Top errors: ${sorted.map(([k, v]) => `${k} (${v}x)`).join('; ')}.`);
  } else if (errorLogs.ok) {
    findings.push('No ERROR-level entries found in the collected JSONL service logs.');
  }

  for (const s of outbox.services || []) {
    if (s.outbox && (s.outbox.FAILED > 0 || s.outbox.PENDING > 100)) {
      findings.push(`Outbox backlog/failures in ${s.service}: pending=${s.outbox.PENDING}, failed=${s.outbox.FAILED}.`);
    }
  }

  if (errRateProm.ok && errRateProm.result.length > 0) {
    const summary = errRateProm.result
      .map((r) => `${r.metric.service} HTTP ${r.metric.status_code}: ${Number(r.value[1]).toFixed(2)} req/s`)
      .join(', ');
    findings.push(`Prometheus 4xx/5xx rates (5m window): ${summary}.`);
  }
  if (loadShedProm.ok && loadShedProm.result.length > 0) {
    const shed = loadShedProm.result
      .map((r) => `${r.metric.reason}: ${Number(r.value[1]).toFixed(2)} req/s`)
      .join(', ');
    findings.push(`Gateway load shedding active: ${shed}.`);
  }

  // Optional LLM synthesis if API key is explicitly provided
  let answer = null;
  const openAiKey = process.env.OPENAI_API_KEY;
  if (openAiKey) {
    try {
      const llmResp = await fetchWithTimeout(
        'https://api.openai.com/v1/chat/completions',
        {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${openAiKey}`,
          },
          body: JSON.stringify({
            model: 'gpt-4o-mini',
            messages: [
              {
                role: 'system',
                content: 'You are Blinkut Flash Sale AI Ops assistant. Answer ONLY using the real evidence JSON provided. Never invent numbers, timestamps, or incidents.',
              },
              {
                role: 'user',
                content: `Question: ${question}\n\nEvidence:\n${JSON.stringify({ findings, health, oversell, outbox, errRateProm, loadShedProm, p95Prom, recent_errors: errorLogs.entries.slice(0, 10) })}`,
              },
            ],
            temperature: 0.1,
          }),
        },
        10000
      );
      if (llmResp.ok) {
        const llmData = await llmResp.json();
        answer = llmData.choices?.[0]?.message?.content || null;
      }
    } catch {
      // fall back to grounded deterministic answer
    }
  }

  if (!answer) {
    answer =
      findings.length > 0
        ? `Grounded analysis for "${question}":\n- ${findings.join('\n- ')}`
        : `No anomalies observed in live metrics or logs for "${question}".`;
  }

  return {
    question,
    answer,
    grounded_on_live_data: true,
    llm_used: Boolean(openAiKey && answer && !answer.startsWith('Grounded analysis')),
    evidence: {
      health,
      oversell,
      outbox,
      prometheus: {
        error_rates_5m: errRateProm,
        load_shed_5m: loadShedProm,
        p95_latency_5m: p95Prom,
        checkout_orders: checkoutProm,
        payments_processed: paymentProm,
      },
      logs: {
        error_count: errorLogs.entries?.length || 0,
        warn_count: warnLogs.entries?.length || 0,
        recent_errors: (errorLogs.entries || []).slice(0, 15),
        recent_warnings: (warnLogs.entries || []).slice(0, 10),
        log_source_available: errorLogs.ok,
      },
    },
    analyzed_at: new Date().toISOString(),
  };
}

module.exports = {
  queryPrometheus,
  queryPrometheusRange,
  searchLogs,
  getServiceHealth,
  checkOversellInvariant,
  getOutboxStatus,
  analyzeIncident,
};

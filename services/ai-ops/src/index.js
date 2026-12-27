const express = require('express');
const {
  envInt,
  createLogger,
  createMetrics,
  correlationMiddleware,
  requestLoggingMiddleware,
  createErrorHandler,
  asyncHandler,
} = require('@blinkut/shared');
const {
  queryPrometheus,
  queryPrometheusRange,
  searchLogs,
  getServiceHealth,
  checkOversellInvariant,
  getOutboxStatus,
  analyzeIncident,
} = require('./tools');

const SERVICE_NAME = 'ai-ops';
const PORT = envInt('AIOPS_SERVICE_PORT', 3006);

const logger = createLogger(SERVICE_NAME);
const metrics = createMetrics(SERVICE_NAME);

const app = express();
app.use(express.json({ limit: '1mb' }));
app.use(correlationMiddleware);
app.use(metrics.middleware);
app.use(requestLoggingMiddleware(logger));

app.get('/health', (_req, res) => {
  res.json({ status: 'ok', service: SERVICE_NAME, mcp_available: true, timestamp: new Date().toISOString() });
});

app.get('/ready', (_req, res) => {
  res.json({ status: 'ready', service: SERVICE_NAME });
});

app.get('/metrics', metrics.metricsHandler);

app.get('/tools', (_req, res) => {
  res.json({
    tools: [
      { name: 'query_prometheus', description: 'Run a live PromQL instant query against Prometheus' },
      { name: 'query_prometheus_range', description: 'Run a live PromQL range query' },
      { name: 'search_logs', description: 'Search structured JSONL logs across all Blinkut services' },
      { name: 'get_service_health', description: 'Check live /health endpoints for all backend services' },
      { name: 'check_oversell_invariant', description: 'Verify zero-oversell invariant directly against Inventory DB' },
      { name: 'get_outbox_status', description: 'Inspect pending/published/failed transactional outbox events' },
    ],
  });
});

app.post('/ask', asyncHandler(async (req, res) => {
  const question = String(req.body?.question || req.body?.query || 'What is the current health and error status?').trim();
  const report = await analyzeIncident(question);
  res.json(report);
}));

app.post('/tools/query_prometheus', asyncHandler(async (req, res) => {
  const { query, start, end, step } = req.body || {};
  if (!query) return res.status(400).json({ error: 'query is required' });
  const data = start && end ? await queryPrometheusRange(query, start, end, step) : await queryPrometheus(query);
  res.json(data);
}));

app.post('/tools/search_logs', (req, res) => {
  res.json(searchLogs(req.body || {}));
});

app.get('/tools/service_health', asyncHandler(async (_req, res) => {
  res.json(await getServiceHealth());
}));

app.get('/tools/oversell_audit', asyncHandler(async (_req, res) => {
  res.json(await checkOversellInvariant());
}));

app.get('/tools/outbox_status', asyncHandler(async (_req, res) => {
  res.json(await getOutboxStatus());
}));

app.use(createErrorHandler(logger));

const server = app.listen(PORT, () => {
  logger.info({ port: PORT }, `${SERVICE_NAME} listening`);
});

process.on('SIGTERM', () => server.close(() => process.exit(0)));
process.on('SIGINT', () => server.close(() => process.exit(0)));

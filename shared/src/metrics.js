const client = require('prom-client');

function createMetrics(serviceName) {
  const register = new client.Registry();
  register.setDefaultLabels({ service: serviceName });
  client.collectDefaultMetrics({ register });

  const httpRequestsTotal = new client.Counter({
    name: 'http_requests_total',
    help: 'Total number of HTTP requests',
    labelNames: ['method', 'route', 'status_code'],
    registers: [register],
  });

  const httpRequestDurationSeconds = new client.Histogram({
    name: 'http_request_duration_seconds',
    help: 'Duration of HTTP requests in seconds',
    labelNames: ['method', 'route', 'status_code'],
    buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
    registers: [register],
  });

  const httpRequestsInFlight = new client.Gauge({
    name: 'http_requests_in_flight',
    help: 'Number of HTTP requests currently in flight',
    registers: [register],
  });

  const outboxPublishedTotal = new client.Counter({
    name: 'outbox_events_published_total',
    help: 'Total outbox events published to Kafka/Redpanda',
    labelNames: ['event_type', 'topic'],
    registers: [register],
  });

  const outboxPublishErrorsTotal = new client.Counter({
    name: 'outbox_events_publish_errors_total',
    help: 'Total outbox publish failures',
    labelNames: ['topic'],
    registers: [register],
  });

  const kafkaMessagesConsumedTotal = new client.Counter({
    name: 'kafka_messages_consumed_total',
    help: 'Total Kafka messages consumed',
    labelNames: ['topic', 'event_type', 'status'],
    registers: [register],
  });

  const dlqMessagesTotal = new client.Counter({
    name: 'dlq_messages_total',
    help: 'Total messages routed to Dead Letter Queue',
    labelNames: ['source_topic', 'dlq_topic'],
    registers: [register],
  });

  function normalizeRoute(req) {
    if (req.route && req.route.path) {
      return `${req.baseUrl || ''}${req.route.path}`;
    }
    const raw = (req.originalUrl || req.url || '/').split('?')[0];
    return raw
      .replace(/\/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/gi, '/:uuid')
      .replace(/\/(store|product|order|res|pay)_[a-zA-Z0-9_-]+/g, '/$1_:id');
  }

  function middleware(req, res, next) {
    if (req.path === '/metrics') {
      return next();
    }
    const start = process.hrtime.bigint();
    httpRequestsInFlight.inc();

    let recorded = false;
    const record = () => {
      if (recorded) return;
      recorded = true;
      httpRequestsInFlight.dec();
      const elapsedNs = Number(process.hrtime.bigint() - start);
      const elapsedSec = elapsedNs / 1e9;
      const route = normalizeRoute(req);
      const labels = {
        method: req.method,
        route,
        status_code: String(res.statusCode),
      };
      httpRequestsTotal.inc(labels);
      httpRequestDurationSeconds.observe(labels, elapsedSec);
    };

    res.on('finish', record);
    res.on('close', record);
    next();
  }

  async function metricsHandler(_req, res) {
    res.set('Content-Type', register.contentType);
    res.end(await register.metrics());
  }

  return {
    register,
    client,
    middleware,
    metricsHandler,
    httpRequestsTotal,
    httpRequestDurationSeconds,
    httpRequestsInFlight,
    outboxPublishedTotal,
    outboxPublishErrorsTotal,
    kafkaMessagesConsumedTotal,
    dlqMessagesTotal,
  };
}

module.exports = { createMetrics };

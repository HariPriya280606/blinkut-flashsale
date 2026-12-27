const { v4: uuidv4 } = require('uuid');
const { runWithContext, getCorrelationId } = require('./logger');

function correlationMiddleware(req, res, next) {
  const incoming = req.headers['x-correlation-id'];
  const correlationId = typeof incoming === 'string' && incoming.trim() ? incoming.trim() : uuidv4();
  req.correlationId = correlationId;
  res.setHeader('x-correlation-id', correlationId);
  runWithContext({ correlationId }, () => next());
}

function requestLoggingMiddleware(logger) {
  return (req, res, next) => {
    if (req.path === '/health' || req.path === '/ready' || req.path === '/metrics') {
      return next();
    }
    const start = Date.now();
    res.on('finish', () => {
      const durationMs = Date.now() - start;
      const logLevel = res.statusCode >= 500 ? 'error' : res.statusCode >= 400 ? 'warn' : 'info';
      logger[logLevel](
        {
          method: req.method,
          path: req.originalUrl || req.url,
          status_code: res.statusCode,
          duration_ms: durationMs,
          user_id: req.user?.sub || req.headers['x-user-id'] || undefined,
        },
        'HTTP request completed'
      );
    });
    next();
  };
}

function createErrorHandler(logger) {
  return (err, req, res, _next) => {
    const status = err.statusCode || err.status || 500;
    const code = err.code || (status >= 500 ? 'INTERNAL_ERROR' : 'BAD_REQUEST');
    logger.error(
      {
        err: err.message,
        stack: status >= 500 ? err.stack : undefined,
        code,
        status_code: status,
        path: req.originalUrl || req.url,
      },
      'Request error'
    );
    if (res.headersSent) return;
    res.status(status).json({
      error: err.message || 'Internal Server Error',
      code,
      correlation_id: req.correlationId || getCorrelationId(),
    });
  };
}

function asyncHandler(fn) {
  return (req, res, next) => {
    Promise.resolve(fn(req, res, next)).catch(next);
  };
}

async function fetchWithTimeout(url, options = {}, timeoutMs = 5000) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), timeoutMs);
  const correlationId = getCorrelationId();

  const headers = {
    ...(options.headers || {}),
  };
  if (correlationId && !headers['x-correlation-id']) {
    headers['x-correlation-id'] = correlationId;
  }

  try {
    return await fetch(url, {
      ...options,
      headers,
      signal: controller.signal,
    });
  } finally {
    clearTimeout(timeout);
  }
}

function internalAuthMiddleware(req, res, next) {
  const expected = process.env.INTERNAL_API_KEY;
  if (!expected) return next();
  const provided = req.headers['x-internal-api-key'];
  if (provided !== expected) {
    return res.status(403).json({ error: 'Forbidden: invalid internal API key' });
  }
  return next();
}

module.exports = {
  correlationMiddleware,
  requestLoggingMiddleware,
  createErrorHandler,
  asyncHandler,
  fetchWithTimeout,
  internalAuthMiddleware,
};

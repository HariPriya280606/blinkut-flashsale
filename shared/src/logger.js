const fs = require('fs');
const path = require('path');
const { AsyncLocalStorage } = require('async_hooks');
const pino = require('pino');

const contextStorage = new AsyncLocalStorage();

function getCorrelationId() {
  const store = contextStorage.getStore();
  return store ? store.correlationId : undefined;
}

function runWithContext(context, fn) {
  return contextStorage.run(context, fn);
}

function createLogger(serviceName) {
  const level = process.env.LOG_LEVEL || 'info';
  const logDir = process.env.LOG_FILE_DIR;

  const streams = [{ stream: process.stdout }];

  if (logDir) {
    try {
      fs.mkdirSync(logDir, { recursive: true });
      const logPath = path.join(logDir, `${serviceName}.jsonl`);
      streams.push({ stream: fs.createWriteStream(logPath, { flags: 'a' }) });
    } catch {
      // Fallback gracefully to stdout if log directory is not writable
    }
  }

  return pino(
    {
      level,
      base: { service: serviceName },
      timestamp: pino.stdTimeFunctions.isoTime,
      formatters: {
        level(label) {
          return { level: label };
        },
      },
      mixin() {
        const correlationId = getCorrelationId();
        return correlationId ? { correlation_id: correlationId } : {};
      },
    },
    pino.multistream(streams)
  );
}

module.exports = {
  createLogger,
  getCorrelationId,
  runWithContext,
  contextStorage,
};

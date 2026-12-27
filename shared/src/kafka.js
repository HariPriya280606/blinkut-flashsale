const { Kafka, logLevel } = require('kafkajs');
const { envString } = require('./config');
const { validateEventEnvelope } = require('./events');

function createKafkaClient(clientId) {
  const brokers = envString('KAFKA_BROKERS', 'localhost:19092')
    .split(',')
    .map((b) => b.trim())
    .filter(Boolean);

  return new Kafka({
    clientId: clientId || envString('KAFKA_CLIENT_ID', 'blinkut'),
    brokers,
    logLevel: logLevel.WARN,
    retry: {
      initialRetryTime: 250,
      retries: 8,
    },
  });
}

async function ensureTopics(kafka, topics, numPartitions = 6) {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const existing = await admin.listTopics();
    const toCreate = topics
      .filter((t) => !existing.includes(t))
      .map((topic) => ({
        topic,
        numPartitions,
        replicationFactor: 1,
      }));
    if (toCreate.length > 0) {
      await admin.createTopics({ topics: toCreate, waitForLeaders: true });
    }
  } finally {
    await admin.disconnect();
  }
}

/**
 * Starts an idempotent Kafka consumer with retry + Dead Letter Queue (DLQ) routing.
 */
async function startIdempotentConsumer({
  kafka,
  groupId,
  topics,
  dlqTopic,
  pool,
  processedTable,
  handler,
  logger,
  metrics,
  maxRetries = 3,
}) {
  const consumer = kafka.consumer({ groupId });
  const dlqProducer = kafka.producer({ idempotent: true });

  await dlqProducer.connect();
  await consumer.connect();
  await consumer.subscribe({ topics, fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const rawValue = message.value ? message.value.toString('utf8') : '';
      let event;
      try {
        event = JSON.parse(rawValue);
      } catch (parseErr) {
        logger.error({ topic, partition, offset: message.offset, err: parseErr.message }, 'Invalid JSON message; routing to DLQ');
        await publishToDlq(dlqProducer, dlqTopic, topic, rawValue, 'INVALID_JSON', parseErr.message, metrics);
        return;
      }

      const validation = validateEventEnvelope(event);
      if (!validation.valid) {
        logger.error({ topic, event_id: event.event_id, reason: validation.reason }, 'Event schema validation failed; routing to DLQ');
        await publishToDlq(dlqProducer, dlqTopic, topic, event, 'SCHEMA_INVALID', validation.reason, metrics);
        return;
      }

      let lastErr;
      for (let attempt = 1; attempt <= maxRetries; attempt++) {
        const client = await pool.connect();
        try {
          await client.query('BEGIN');
          // Idempotency guard: skip if this event_id was already processed by this consumer group
          const dup = await client.query(
            `INSERT INTO ${processedTable} (event_id, consumer_group, event_type) VALUES ($1, $2, $3) ON CONFLICT (event_id, consumer_group) DO NOTHING RETURNING event_id`,
            [event.event_id, groupId, event.event_type]
          );
          if (dup.rowCount === 0) {
            await client.query('COMMIT');
            if (metrics) {
              metrics.kafkaMessagesConsumedTotal.inc({ topic, event_type: event.event_type, status: 'duplicate_skipped' });
            }
            logger.debug({ event_id: event.event_id, event_type: event.event_type, groupId }, 'Duplicate event skipped');
            return;
          }

          await handler({ event, topic, partition, offset: message.offset, client });
          await client.query('COMMIT');

          if (metrics) {
            metrics.kafkaMessagesConsumedTotal.inc({ topic, event_type: event.event_type, status: 'processed' });
          }
          return;
        } catch (err) {
          lastErr = err;
          try {
            await client.query('ROLLBACK');
          } catch {
            // ignore rollback error
          }
          logger.warn(
            { topic, event_id: event.event_id, event_type: event.event_type, attempt, maxRetries, err: err.message },
            'Error processing Kafka message; retrying'
          );
          if (attempt < maxRetries) {
            await new Promise((r) => setTimeout(r, 150 * attempt));
          }
        } finally {
          client.release();
        }
      }

      if (metrics) {
        metrics.kafkaMessagesConsumedTotal.inc({ topic, event_type: event.event_type, status: 'dlq' });
      }
      logger.error({ topic, dlqTopic, event_id: event.event_id, err: lastErr?.message }, 'Exhausted retries; routing message to DLQ');
      await publishToDlq(dlqProducer, dlqTopic, topic, event, 'PROCESSING_FAILED', lastErr?.message || 'unknown', metrics);
    },
  });

  return {
    consumer,
    dlqProducer,
    stop: async () => {
      await consumer.disconnect();
      await dlqProducer.disconnect();
    },
  };
}

async function publishToDlq(producer, dlqTopic, sourceTopic, originalPayload, errorCode, errorMessage, metrics) {
  if (!dlqTopic) return;
  try {
    await producer.send({
      topic: dlqTopic,
      messages: [
        {
          key: originalPayload?.event_id || String(Date.now()),
          value: JSON.stringify({
            source_topic: sourceTopic,
            error_code: errorCode,
            error_message: errorMessage,
            failed_at: new Date().toISOString(),
            original_event: originalPayload,
          }),
        },
      ],
    });
    if (metrics) {
      metrics.dlqMessagesTotal.inc({ source_topic: sourceTopic, dlq_topic: dlqTopic });
    }
  } catch {
    // caller already logs; avoid crashing consumer loop
  }
}

module.exports = {
  createKafkaClient,
  ensureTopics,
  startIdempotentConsumer,
  publishToDlq,
};

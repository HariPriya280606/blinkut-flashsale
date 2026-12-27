const { EVENT_TOPICS, buildEventEnvelope } = require('./events');

/**
 * Inserts an event into the service's transactional outbox table inside an existing DB transaction.
 */
async function insertOutboxEvent(client, outboxTable, eventInput) {
  const envelope = eventInput.event_id
    ? eventInput
    : buildEventEnvelope(eventInput);
  const topic = EVENT_TOPICS[envelope.event_type];
  if (!topic) {
    throw new Error(`No topic mapping for event type ${envelope.event_type}`);
  }

  const res = await client.query(
    `INSERT INTO ${outboxTable} (
       event_id, event_type, topic, partition_key, aggregate_type, aggregate_id,
       version, correlation_id, payload, status
     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'PENDING')
     RETURNING id, event_id`,
    [
      envelope.event_id,
      envelope.event_type,
      topic,
      envelope.partition_key,
      envelope.aggregate_type,
      envelope.aggregate_id,
      envelope.version,
      envelope.correlation_id,
      JSON.stringify(envelope),
    ]
  );
  return res.rows[0];
}

/**
 * Background worker that polls a service's outbox table using FOR UPDATE SKIP LOCKED
 * and publishes events to Kafka/Redpanda preserving partition_key ordering.
 */
function startOutboxPublisher({
  pool,
  outboxTable,
  producer,
  logger,
  metrics,
  pollIntervalMs = 500,
  batchSize = 50,
  maxRetries = 5,
}) {
  let stopped = false;
  let running = false;
  let timer = null;

  async function flushOnce() {
    if (stopped || running) return 0;
    running = true;
    let publishedCount = 0;

    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const { rows } = await client.query(
        `SELECT id, event_id, event_type, topic, partition_key, payload, retry_count
         FROM ${outboxTable}
         WHERE status = 'PENDING' AND (next_retry_at IS NULL OR next_retry_at <= NOW())
         ORDER BY id ASC
         LIMIT $1
         FOR UPDATE SKIP LOCKED`,
        [batchSize]
      );

      if (rows.length === 0) {
        await client.query('COMMIT');
        return 0;
      }

      for (const row of rows) {
        try {
          const messageValue = typeof row.payload === 'string' ? row.payload : JSON.stringify(row.payload);
          await producer.send({
            topic: row.topic,
            messages: [
              {
                key: row.partition_key,
                value: messageValue,
                headers: {
                  'event-id': row.event_id,
                  'event-type': row.event_type,
                },
              },
            ],
          });

          await client.query(
            `UPDATE ${outboxTable}
             SET status = 'PUBLISHED', published_at = NOW(), last_error = NULL
             WHERE id = $1`,
            [row.id]
          );
          publishedCount += 1;
          if (metrics) {
            metrics.outboxPublishedTotal.inc({ event_type: row.event_type, topic: row.topic });
          }
        } catch (err) {
          const nextRetryCount = row.retry_count + 1;
          const nextStatus = nextRetryCount >= maxRetries ? 'FAILED' : 'PENDING';
          const backoffSeconds = Math.min(2 ** nextRetryCount, 60);
          await client.query(
            `UPDATE ${outboxTable}
             SET retry_count = $1,
                 status = $2,
                 last_error = $3,
                 next_retry_at = NOW() + ($4 || ' seconds')::interval
             WHERE id = $5`,
            [nextRetryCount, nextStatus, err.message, String(backoffSeconds), row.id]
          );
          if (metrics) {
            metrics.outboxPublishErrorsTotal.inc({ topic: row.topic });
          }
          logger.warn(
            { outboxTable, event_id: row.event_id, retry: nextRetryCount, status: nextStatus, err: err.message },
            'Outbox publish failed'
          );
        }
      }

      await client.query('COMMIT');
      return publishedCount;
    } catch (err) {
      try {
        await client.query('ROLLBACK');
      } catch {
        // ignore
      }
      logger.error({ outboxTable, err: err.message }, 'Outbox polling cycle failed');
      return 0;
    } finally {
      client.release();
      running = false;
    }
  }

  function schedule() {
    if (stopped) return;
    timer = setTimeout(async () => {
      const sent = await flushOnce();
      if (!stopped) {
        // If batch was full, poll again immediately to drain backlog fast
        if (sent >= batchSize) {
          setImmediate(schedule);
        } else {
          schedule();
        }
      }
    }, pollIntervalMs);
    timer.unref();
  }

  schedule();

  return {
    flushOnce,
    stop: () => {
      stopped = true;
      if (timer) clearTimeout(timer);
    },
  };
}

/**
 * Marks published/failed outbox events back to PENDING for deterministic replay.
 */
async function replayOutboxEvents(pool, outboxTable, { fromId = 0, eventType, status } = {}) {
  const conditions = ['id >= $1'];
  const params = [fromId];
  if (eventType) {
    params.push(eventType);
    conditions.push(`event_type = $${params.length}`);
  }
  if (status) {
    params.push(status);
    conditions.push(`status = $${params.length}`);
  } else {
    conditions.push(`status IN ('PUBLISHED', 'FAILED')`);
  }

  const res = await pool.query(
    `UPDATE ${outboxTable}
     SET status = 'PENDING', retry_count = 0, next_retry_at = NULL, last_error = NULL
     WHERE ${conditions.join(' AND ')}
     RETURNING id, event_id, event_type`,
    params
  );
  return res.rows;
}

module.exports = {
  insertOutboxEvent,
  startOutboxPublisher,
  replayOutboxEvents,
};

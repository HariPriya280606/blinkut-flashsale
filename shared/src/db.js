const { Pool } = require('pg');
const { envString, envInt } = require('./config');

function createPool(options = {}) {
  const connectionString = envString('DATABASE_URL');
  const poolConfig = connectionString
    ? { connectionString }
    : {
        host: envString('PGHOST', 'localhost'),
        port: envInt('PGPORT', 5432),
        user: envString('PGUSER', 'blinkut'),
        password: envString('PGPASSWORD', 'blinkut_pass'),
        database: envString('PGDATABASE', 'blinkut'),
      };

  const pool = new Pool({
    ...poolConfig,
    max: options.max || envInt('PG_POOL_MAX', 20),
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 5000,
    ...options,
  });

  return pool;
}

async function withTransaction(pool, fn, { isolationLevel } = {}) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    if (isolationLevel) {
      await client.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
    }
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch {
      // ignore rollback error when connection already dropped
    }
    throw err;
  } finally {
    client.release();
  }
}

async function checkDatabase(pool) {
  await pool.query('SELECT 1');
  return true;
}

module.exports = {
  createPool,
  withTransaction,
  checkDatabase,
};

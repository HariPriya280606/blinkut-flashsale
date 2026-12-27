const { test, describe } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { signToken, verifyToken, extractBearerToken } = require('../../shared/src/auth');
const { createBackpressureMiddleware } = require('../../services/api-gateway/src/spikeProtection');

describe('Auth & Spike Protection & AI Ops Log Analysis', () => {
  test('JWT signs, extracts, and verifies shopper tokens', () => {
    const token = signToken({ sub: 'user_42', role: 'user' });
    const extracted = extractBearerToken(`Bearer ${token}`);
    assert.equal(extracted, token);
    const decoded = verifyToken(extracted);
    assert.equal(decoded.sub, 'user_42');
    assert.equal(decoded.role, 'user');
  });

  test('backpressure middleware sheds excess concurrency with 429 and Retry-After', () => {
    const mw = createBackpressureMiddleware({ maxInflight: 1, metrics: null });

    const makeMockRes = () => {
      const listeners = {};
      return {
        headers: {},
        statusCode: 200,
        body: null,
        setHeader(k, v) { this.headers[k] = v; },
        status(code) { this.statusCode = code; return this; },
        json(payload) { this.body = payload; return this; },
        on(evt, cb) { listeners[evt] = cb; },
        finish() { if (listeners.finish) listeners.finish(); },
      };
    };

    const req = { path: '/api/cart/reserve' };
    const res1 = makeMockRes();
    let next1Called = false;
    mw(req, res1, () => { next1Called = true; });
    assert.equal(next1Called, true);

    const res2 = makeMockRes();
    let next2Called = false;
    mw(req, res2, () => { next2Called = true; });
    assert.equal(next2Called, false);
    assert.equal(res2.statusCode, 429);
    assert.equal(res2.headers['Retry-After'], '1');
    assert.equal(res2.body.code, 'LOAD_SHEDDING');

    // Finish first request -> slot frees up
    res1.finish();
    const res3 = makeMockRes();
    let next3Called = false;
    mw(req, res3, () => { next3Called = true; });
    assert.equal(next3Called, true);
  });

  test('AI Ops searchLogs parses real JSONL service logs accurately', () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'blinkut-logs-'));
    const logFile = path.join(tmpDir, 'checkout-service.jsonl');
    fs.writeFileSync(
      logFile,
      [
        JSON.stringify({ level: 'info', time: '2026-12-27T20:02:55Z', service: 'checkout-service', msg: 'Order created' }),
        JSON.stringify({ level: 'error', time: '2026-12-27T20:03:05Z', service: 'checkout-service', correlation_id: 'corr-abc', err: 'Payment timeout' }),
      ].join('\n')
    );

    process.env.LOG_FILE_DIR = tmpDir;
    delete require.cache[require.resolve('../../services/ai-ops/src/tools')];
    const { searchLogs } = require('../../services/ai-ops/src/tools');

    const res = searchLogs({ service: 'checkout-service', level: 'error' });
    assert.equal(res.ok, true);
    assert.equal(res.count, 1);
    assert.equal(res.entries[0].err, 'Payment timeout');
    assert.equal(res.entries[0].correlation_id, 'corr-abc');

    fs.rmSync(tmpDir, { recursive: true, force: true });
  });
});

const { test, describe } = require('node:test');
const assert = require('node:assert/strict');
const {
  signWebhookPayload,
  parseSignatureHeader,
  verifyWebhookSignature,
} = require('../../shared/src/signature');

const SECRET = 'whsec_aiopen_r2_test';

describe('HMAC-SHA256 Webhook Signature Verification', () => {
  test('signs and verifies exact <t>.<rawBody> format', () => {
    const now = 1700000000;
    const rawBody = JSON.stringify({ event: 'PaymentSucceeded', order_id: 'order_123', amount: 79900 });
    const signed = signWebhookPayload(rawBody, SECRET, now);

    assert.match(signed.header, /^t=1700000000,v1=[0-9a-f]{64}$/);

    const parsed = parseSignatureHeader(signed.header);
    assert.equal(parsed.timestamp, now);
    assert.equal(parsed.signatures.length, 1);

    const check = verifyWebhookSignature({
      rawBody: Buffer.from(rawBody, 'utf8'),
      headerValue: signed.header,
      secret: SECRET,
      toleranceSeconds: 300,
      nowSeconds: now + 10,
    });
    assert.equal(check.valid, true);
  });

  test('rejects tampered raw body even with whitespace change', () => {
    const now = 1700000000;
    const rawBody = '{"event":"PaymentSucceeded","order_id":"order_123"}';
    const signed = signWebhookPayload(rawBody, SECRET, now);
    const tampered = '{"event": "PaymentSucceeded", "order_id": "order_123"}';

    const check = verifyWebhookSignature({
      rawBody: tampered,
      headerValue: signed.header,
      secret: SECRET,
      nowSeconds: now,
    });
    assert.equal(check.valid, false);
    assert.equal(check.reason, 'SIGNATURE_MISMATCH');
  });

  test('rejects stale timestamps beyond tolerance', () => {
    const now = 1700000000;
    const rawBody = '{"event":"PaymentSucceeded"}';
    const signed = signWebhookPayload(rawBody, SECRET, now - 600);

    const check = verifyWebhookSignature({
      rawBody,
      headerValue: signed.header,
      secret: SECRET,
      toleranceSeconds: 300,
      nowSeconds: now,
    });
    assert.equal(check.valid, false);
    assert.equal(check.reason, 'TIMESTAMP_OUT_OF_TOLERANCE');
  });

  test('rejects missing or malformed X-Signature headers', () => {
    assert.equal(
      verifyWebhookSignature({ rawBody: '{}', headerValue: '', secret: SECRET }).valid,
      false
    );
    assert.equal(
      verifyWebhookSignature({ rawBody: '{}', headerValue: 'v1=abcd', secret: SECRET }).valid,
      false
    );
  });
});

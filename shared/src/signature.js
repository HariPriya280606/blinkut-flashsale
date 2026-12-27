const crypto = require('crypto');

const DEFAULT_TOLERANCE_SECONDS = 300;

/**
 * Generates Stripe-style HMAC-SHA256 webhook signature header:
 * X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256>
 * Signed message: <t>.<raw request body>
 */
function signWebhookPayload(rawBody, secret, timestamp = Math.floor(Date.now() / 1000)) {
  const bodyStr = Buffer.isBuffer(rawBody) ? rawBody.toString('utf8') : String(rawBody);
  const signedPayload = `${timestamp}.${bodyStr}`;
  const signature = crypto
    .createHmac('sha256', secret)
    .update(signedPayload, 'utf8')
    .digest('hex');

  return {
    timestamp,
    signature,
    header: `t=${timestamp},v1=${signature}`,
  };
}

/**
 * Parses X-Signature header into { t, v1 }.
 */
function parseSignatureHeader(headerValue) {
  if (!headerValue || typeof headerValue !== 'string') {
    return null;
  }
  const parts = headerValue.split(',').map((p) => p.trim());
  let t = null;
  const signatures = [];

  for (const part of parts) {
    const eqIdx = part.indexOf('=');
    if (eqIdx === -1) continue;
    const key = part.slice(0, eqIdx).trim();
    const val = part.slice(eqIdx + 1).trim();
    if (key === 't') {
      const parsed = Number.parseInt(val, 10);
      if (!Number.isNaN(parsed) && /^\d+$/.test(val)) {
        t = parsed;
      }
    } else if (key === 'v1' && val) {
      signatures.push(val);
    }
  }

  if (t === null || signatures.length === 0) {
    return null;
  }

  return { timestamp: t, signatures };
}

/**
 * Verifies X-Signature header using constant-time HMAC-SHA256 comparison.
 */
function verifyWebhookSignature({
  rawBody,
  headerValue,
  secret,
  toleranceSeconds = DEFAULT_TOLERANCE_SECONDS,
  nowSeconds = Math.floor(Date.now() / 1000),
}) {
  if (!secret) {
    return { valid: false, reason: 'MISSING_SECRET' };
  }
  const parsed = parseSignatureHeader(headerValue);
  if (!parsed) {
    return { valid: false, reason: 'INVALID_SIGNATURE_HEADER' };
  }

  if (toleranceSeconds > 0 && Math.abs(nowSeconds - parsed.timestamp) > toleranceSeconds) {
    return { valid: false, reason: 'TIMESTAMP_OUT_OF_TOLERANCE', timestamp: parsed.timestamp };
  }

  const bodyStr = Buffer.isBuffer(rawBody) ? rawBody.toString('utf8') : String(rawBody);
  const expected = crypto
    .createHmac('sha256', secret)
    .update(`${parsed.timestamp}.${bodyStr}`, 'utf8')
    .digest('hex');

  const expectedBuf = Buffer.from(expected, 'hex');
  for (const candidate of parsed.signatures) {
    if (!/^[0-9a-fA-F]+$/.test(candidate) || candidate.length !== expected.length) {
      continue;
    }
    const candidateBuf = Buffer.from(candidate, 'hex');
    if (
      candidateBuf.length === expectedBuf.length &&
      crypto.timingSafeEqual(candidateBuf, expectedBuf)
    ) {
      return { valid: true, timestamp: parsed.timestamp };
    }
  }

  return { valid: false, reason: 'SIGNATURE_MISMATCH' };
}

module.exports = {
  signWebhookPayload,
  parseSignatureHeader,
  verifyWebhookSignature,
};

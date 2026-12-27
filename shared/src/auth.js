const jwt = require('jsonwebtoken');

function getJwtSecret() {
  return process.env.JWT_SECRET || 'blinkut_dev_jwt_secret_change_in_production_2026';
}

function signToken(payload, options = {}) {
  return jwt.sign(payload, getJwtSecret(), {
    expiresIn: options.expiresIn || process.env.JWT_EXPIRES_IN || '24h',
    issuer: 'blinkut-flash-sale',
  });
}

function verifyToken(token) {
  return jwt.verify(token, getJwtSecret(), {
    issuer: 'blinkut-flash-sale',
  });
}

function extractBearerToken(authHeader) {
  if (!authHeader || typeof authHeader !== 'string') return null;
  const parts = authHeader.split(' ');
  if (parts.length === 2 && parts[0].toLowerCase() === 'bearer' && parts[1]) {
    return parts[1].trim();
  }
  return null;
}

module.exports = {
  signToken,
  verifyToken,
  extractBearerToken,
};

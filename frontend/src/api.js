const API_BASE = import.meta.env.VITE_API_BASE_URL || '';

function genIdempotencyKey() {
  return `idem_${Date.now()}_${Math.random().toString(36).slice(2, 10)}`;
}

async function parseJson(resp) {
  const text = await resp.text();
  try {
    return text ? JSON.parse(text) : {};
  } catch {
    return { raw: text };
  }
}

export async function createGuestSession(name = 'Flash Sale Shopper') {
  const resp = await fetch(`${API_BASE}/api/auth/guest`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ name }),
  });
  const data = await parseJson(resp);
  if (!resp.ok) throw new Error(data.error || 'Failed to sign in');
  return data;
}

export async function fetchStores(limit = 50) {
  const resp = await fetch(`${API_BASE}/api/stores?limit=${limit}`);
  const data = await parseJson(resp);
  if (!resp.ok) throw new Error(data.error || 'Failed to load stores');
  return data;
}

export async function fetchStoreProducts(storeId) {
  const resp = await fetch(`${API_BASE}/api/stores/${encodeURIComponent(storeId)}/products`);
  const data = await parseJson(resp);
  if (!resp.ok) throw new Error(data.error || 'Failed to load catalog');
  return data;
}

export async function reserveItem({ token, storeId, productId, qty }) {
  const resp = await fetch(`${API_BASE}/api/cart/reserve`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${token}`,
    },
    body: JSON.stringify({ store_id: storeId, product_id: productId, qty }),
  });
  const data = await parseJson(resp);
  const retryAfter = resp.headers.get('Retry-After');
  return { ok: resp.ok, status: resp.status, data, retryAfter };
}

export async function checkoutOrder({ token, reservationId, idempotencyKey, mockPayment }) {
  const headers = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${token}`,
    'Idempotency-Key': idempotencyKey || genIdempotencyKey(),
  };
  if (mockPayment && mockPayment !== 'auto') {
    headers['x-mock-payment'] = mockPayment;
  }
  const resp = await fetch(`${API_BASE}/api/checkout`, {
    method: 'POST',
    headers,
    body: JSON.stringify({ reservation_id: reservationId }),
  });
  const data = await parseJson(resp);
  return { ok: resp.ok, status: resp.status, data };
}

export async function fetchOrder({ token, orderId }) {
  const resp = await fetch(`${API_BASE}/api/orders/${encodeURIComponent(orderId)}`, {
    headers: { Authorization: `Bearer ${token}` },
  });
  const data = await parseJson(resp);
  if (!resp.ok) throw new Error(data.error || 'Failed to fetch order');
  return data;
}

export async function fetchOrders(token) {
  const resp = await fetch(`${API_BASE}/api/orders`, {
    headers: { Authorization: `Bearer ${token}` },
  });
  const data = await parseJson(resp);
  if (!resp.ok) return { orders: [] };
  return data;
}

export async function fetchNotifications(token) {
  const resp = await fetch(`${API_BASE}/api/notifications`, {
    headers: { Authorization: `Bearer ${token}` },
  });
  const data = await parseJson(resp);
  if (!resp.ok) return { notifications: [] };
  return data;
}

export async function fetchOversellAudit() {
  const resp = await fetch(`${API_BASE}/api/audit/oversell`);
  const data = await parseJson(resp);
  if (!resp.ok) return null;
  return data;
}

export async function askAiOps(question) {
  const resp = await fetch(`${API_BASE}/api/aiops/ask`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ question }),
  });
  const data = await parseJson(resp);
  if (!resp.ok) throw new Error(data.error || 'AI Ops query failed');
  return data;
}

export { genIdempotencyKey };

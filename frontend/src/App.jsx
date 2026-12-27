import React, { useEffect, useMemo, useState, useCallback } from 'react';
import {
  createGuestSession,
  fetchStores,
  fetchStoreProducts,
  reserveItem,
  checkoutOrder,
  fetchOrder,
  fetchOrders,
  fetchNotifications,
  fetchOversellAudit,
  askAiOps,
  genIdempotencyKey,
} from './api.js';

function useCountdownToNext8PM() {
  const [remaining, setRemaining] = useState('00:00:00');
  useEffect(() => {
    const tick = () => {
      const now = new Date();
      const target = new Date(now);
      target.setHours(20, 0, 0, 0);
      if (now >= target) {
        // Sale is LIVE for 2 hours after 8 PM
        const end = new Date(target.getTime() + 2 * 60 * 60 * 1000);
        if (now <= end) {
          setRemaining('LIVE NOW');
          return;
        }
        target.setDate(target.getDate() + 1);
      }
      const diff = Math.max(0, Math.floor((target.getTime() - now.getTime()) / 1000));
      const h = String(Math.floor(diff / 3600)).padStart(2, '0');
      const m = String(Math.floor((diff % 3600) / 60)).padStart(2, '0');
      const s = String(diff % 60).padStart(2, '0');
      setRemaining(`${h}:${m}:${s}`);
    };
    tick();
    const id = setInterval(tick, 1000);
    return () => clearInterval(id);
  }, []);
  return remaining;
}

function formatPrice(cents, currency = 'INR') {
  const value = (cents || 0) / 100;
  return currency === 'INR' ? `₹${value.toLocaleString('en-IN')}` : `${currency} ${value.toFixed(2)}`;
}

function ReservationTimer({ expiresAt }) {
  const [secsLeft, setSecsLeft] = useState(0);
  useEffect(() => {
    const tick = () => {
      const diff = Math.max(0, Math.floor((new Date(expiresAt).getTime() - Date.now()) / 1000));
      setSecsLeft(diff);
    };
    tick();
    const id = setInterval(tick, 1000);
    return () => clearInterval(id);
  }, [expiresAt]);

  const mins = Math.floor(secsLeft / 60);
  const secs = String(secsLeft % 60).padStart(2, '0');
  return (
    <span className={`ttl-pill ${secsLeft < 30 ? 'ttl-urgent' : ''}`}>
      {secsLeft > 0 ? `Expires in ${mins}:${secs}` : 'Expired'}
    </span>
  );
}

export default function App() {
  const countdown = useCountdownToNext8PM();
  const [session, setSession] = useState(() => {
    try {
      const saved = localStorage.getItem('blinkut_session');
      return saved ? JSON.parse(saved) : null;
    } catch {
      return null;
    }
  });

  const [stores, setStores] = useState([]);
  const [selectedStore, setSelectedStore] = useState('store_1');
  const [catalog, setCatalog] = useState({ products: [], served_from: '', degraded: false, store: null });
  const [loadingCatalog, setLoadingCatalog] = useState(false);
  const [categoryFilter, setCategoryFilter] = useState('ALL');
  const [qtyMap, setQtyMap] = useState({});

  const [reservations, setReservations] = useState([]);
  const [activeTab, setActiveTab] = useState('shop'); // shop | orders | notifications | aiops
  const [orders, setOrders] = useState([]);
  const [notifications, setNotifications] = useState([]);
  const [mockPayment, setMockPayment] = useState('auto');
  const [busyId, setBusyId] = useState(null);
  const [audit, setAudit] = useState(null);
  const [toasts, setToasts] = useState([]);

  // AI Ops state
  const [aiQuestion, setAiQuestion] = useState('Why did checkout errors spike at 20:03?');
  const [aiAnswer, setAiAnswer] = useState(null);
  const [aiLoading, setAiLoading] = useState(false);

  const pushToast = useCallback((type, message) => {
    const id = `${Date.now()}-${Math.random()}`;
    setToasts((prev) => [{ id, type, message }, ...prev].slice(0, 4));
    setTimeout(() => {
      setToasts((prev) => prev.filter((t) => t.id !== id));
    }, 5500);
  }, []);

  // Auto-create guest JWT session for seamless UX
  useEffect(() => {
    if (session?.token) return;
    createGuestSession('Festival Shopper')
      .then((data) => {
        setSession(data);
        localStorage.setItem('blinkut_session', JSON.stringify(data));
      })
      .catch(() => {
        pushToast('error', 'Unable to connect to API Gateway. Ensure backend services are running.');
      });
  }, [session, pushToast]);

  // Load stores
  useEffect(() => {
    fetchStores(100)
      .then((data) => {
        if (data.stores?.length) setStores(data.stores);
      })
      .catch(() => {});
  }, []);

  const loadCatalog = useCallback(async (storeId) => {
    setLoadingCatalog(true);
    try {
      const data = await fetchStoreProducts(storeId);
      setCatalog(data);
    } catch (err) {
      pushToast('error', err.message);
    } finally {
      setLoadingCatalog(false);
    }
  }, [pushToast]);

  useEffect(() => {
    loadCatalog(selectedStore);
  }, [selectedStore, loadCatalog]);

  // Poll oversell audit
  useEffect(() => {
    const refreshAudit = () => fetchOversellAudit().then(setAudit).catch(() => {});
    refreshAudit();
    const id = setInterval(refreshAudit, 8000);
    return () => clearInterval(id);
  }, []);

  // Poll orders & notifications when signed in
  const refreshUserData = useCallback(async () => {
    if (!session?.token) return;
    const [ordData, notifData] = await Promise.all([
      fetchOrders(session.token),
      fetchNotifications(session.token),
    ]);
    setOrders(ordData.orders || []);
    setNotifications(notifData.notifications || []);
  }, [session]);

  useEffect(() => {
    refreshUserData();
    const id = setInterval(refreshUserData, 4000);
    return () => clearInterval(id);
  }, [refreshUserData]);

  const categories = useMemo(() => {
    const set = new Set(['ALL']);
    for (const p of catalog.products || []) set.add(p.category);
    return Array.from(set);
  }, [catalog.products]);

  const filteredProducts = useMemo(() => {
    return (catalog.products || []).filter((p) => categoryFilter === 'ALL' || p.category === categoryFilter);
  }, [catalog.products, categoryFilter]);

  async function handleReserve(product) {
    if (!session?.token) {
      pushToast('error', 'Session not ready yet. Please retry.');
      return;
    }
    const qty = Number(qtyMap[product.id] || 1);
    setBusyId(`reserve:${product.id}`);
    try {
      const res = await reserveItem({
        token: session.token,
        storeId: selectedStore,
        productId: product.id,
        qty,
      });

      if (res.ok) {
        setReservations((prev) => [
          {
            ...res.data,
            product_name: product.name,
            price_cents: product.price_cents,
            idempotency_key: genIdempotencyKey(),
            status: 'ACTIVE',
          },
          ...prev,
        ]);
        pushToast('success', `Reserved ${qty}x ${product.name}! Complete checkout before TTL expires.`);
        setTimeout(() => loadCatalog(selectedStore), 600);
      } else if (res.status === 409) {
        pushToast('error', `Sold out! ${res.data.error || 'No stock left for this item.'}`);
        loadCatalog(selectedStore);
      } else if (res.status === 429) {
        const wait = res.retryAfter || res.data.retry_after_seconds || 1;
        const queueMsg = res.data.queue_position ? ` (queue #${res.data.queue_position})` : '';
        pushToast('warn', `High traffic${queueMsg} — please retry in ${wait}s.`);
      } else {
        pushToast('error', res.data.error || `Reservation failed (${res.status})`);
      }
    } catch (err) {
      pushToast('error', err.message);
    } finally {
      setBusyId(null);
    }
  }

  async function handleCheckout(resItem) {
    if (!session?.token) return;
    setBusyId(`checkout:${resItem.reservation_id}`);
    try {
      const res = await checkoutOrder({
        token: session.token,
        reservationId: resItem.reservation_id,
        idempotencyKey: resItem.idempotency_key,
        mockPayment,
      });

      if (res.ok) {
        const order = res.data;
        pushToast('info', `Order ${order.id.slice(0, 14)}… created (${order.status}). Tracking payment…`);
        setReservations((prev) =>
          prev.filter((r) => r.reservation_id !== resItem.reservation_id)
        );
        setActiveTab('orders');
        refreshUserData();

        // Short polling loop for near-instant payment confirmation UI feedback
        let polls = 0;
        const pollId = setInterval(async () => {
          polls += 1;
          try {
            const latest = await fetchOrder({ token: session.token, orderId: order.id });
            setOrders((prev) => {
              const others = prev.filter((o) => o.id !== latest.id);
              return [latest, ...others];
            });
            if (latest.status === 'CONFIRMED') {
              clearInterval(pollId);
              pushToast('success', `Order ${latest.id.slice(0, 14)}… CONFIRMED!`);
              loadCatalog(selectedStore);
              refreshUserData();
            } else if (latest.status === 'CANCELLED') {
              clearInterval(pollId);
              pushToast('error', `Order ${latest.id.slice(0, 14)}… CANCELLED (${latest.failure_reason || 'payment failed'}). Stock released.`);
              loadCatalog(selectedStore);
              refreshUserData();
            }
          } catch {
            // keep polling briefly
          }
          if (polls >= 15) clearInterval(pollId);
        }, 1000);
      } else {
        pushToast('error', res.data.error || `Checkout failed (${res.status})`);
      }
    } catch (err) {
      pushToast('error', err.message);
    } finally {
      setBusyId(null);
    }
  }

  async function handleAskAiOps(e) {
    e.preventDefault();
    setAiLoading(true);
    try {
      const report = await askAiOps(aiQuestion);
      setAiAnswer(report);
    } catch (err) {
      pushToast('error', err.message);
    } finally {
      setAiLoading(false);
    }
  }

  return (
    <div className="app">
      {/* Toasts */}
      <div className="toast-stack">
        {toasts.map((t) => (
          <div key={t.id} className={`toast toast-${t.type}`}>
            {t.message}
          </div>
        ))}
      </div>

      {/* Header */}
      <header className="topbar">
        <div className="brand">
          <div className="logo">B</div>
          <div>
            <h1>Blinkut Flash Sale</h1>
            <p className="subtitle">500 Dark Stores · Zero-Oversell Inventory Engine</p>
          </div>
        </div>

        <div className="topbar-stats">
          <div className="stat-pill countdown">
            <span className="label">8 PM Drop</span>
            <strong>{countdown}</strong>
          </div>
          {audit && (
            <div className={`stat-pill ${audit.zero_oversell_verified ? 'ok' : 'danger'}`}>
              <span className="label">Oversell Count</span>
              <strong>{audit.negative_stock_count + audit.oversold_sku_count}</strong>
            </div>
          )}
          <div className="store-select-wrap">
            <label htmlFor="store-select">Dark Store</label>
            <select
              id="store-select"
              value={selectedStore}
              onChange={(e) => setSelectedStore(e.target.value)}
            >
              {stores.length > 0 ? (
                stores.map((s) => (
                  <option key={s.id} value={s.id}>
                    {s.id} — {s.city} ({s.zone})
                  </option>
                ))
              ) : (
                <option value="store_1">store_1</option>
              )}
            </select>
          </div>
        </div>
      </header>

      {/* Navigation Tabs */}
      <nav className="tabs">
        <button className={activeTab === 'shop' ? 'active' : ''} onClick={() => setActiveTab('shop')}>
          Flash Sale Catalog
        </button>
        <button className={activeTab === 'orders' ? 'active' : ''} onClick={() => setActiveTab('orders')}>
          Orders ({orders.length})
        </button>
        <button className={activeTab === 'notifications' ? 'active' : ''} onClick={() => setActiveTab('notifications')}>
          Notifications ({notifications.length})
        </button>
        <button className={activeTab === 'aiops' ? 'active' : ''} onClick={() => setActiveTab('aiops')}>
          AI Ops Assistant
        </button>
        <div className="tabs-right">
          {catalog.served_from && (
            <span className={`source-badge ${catalog.degraded ? 'degraded' : ''}`}>
              Source: {catalog.served_from}
            </span>
          )}
          {session?.user && <span className="user-badge">{session.user.id}</span>}
        </div>
      </nav>

      <main className="container">
        {activeTab === 'shop' && (
          <div className="shop-layout">
            <section className="catalog-pane">
              <div className="toolbar">
                <div className="chips">
                  {categories.map((cat) => (
                    <button
                      key={cat}
                      className={`chip ${categoryFilter === cat ? 'active' : ''}`}
                      onClick={() => setCategoryFilter(cat)}
                    >
                      {cat}
                    </button>
                  ))}
                </div>
                <button className="btn-secondary" onClick={() => loadCatalog(selectedStore)} disabled={loadingCatalog}>
                  {loadingCatalog ? 'Refreshing…' : 'Refresh Stock'}
                </button>
              </div>

              <div className="product-grid">
                {filteredProducts.map((p) => {
                  const soldOut = p.available_stock <= 0;
                  const qty = qtyMap[p.id] || 1;
                  return (
                    <article key={p.id} className={`product-card ${soldOut ? 'is-sold-out' : ''}`}>
                      <div className="card-top">
                        <span className="cat-tag">{p.category}</span>
                        <span className={`stock-badge ${soldOut ? 'out' : p.available_stock <= 3 ? 'low' : 'ok'}`}>
                          {soldOut ? 'SOLD OUT' : `${p.available_stock} left`}
                        </span>
                      </div>
                      <h3>{p.name}</h3>
                      <p className="desc">{p.description}</p>
                      <div className="card-meta">
                        <span className="price">{formatPrice(p.price_cents, p.currency)}</span>
                        <span className="sku-meta">
                          R:{p.reserved_stock} · S:{p.sold_stock}
                        </span>
                      </div>
                      <div className="card-actions">
                        <input
                          type="number"
                          min="1"
                          max={Math.max(1, p.available_stock)}
                          value={qty}
                          disabled={soldOut}
                          onChange={(e) =>
                            setQtyMap((prev) => ({
                              ...prev,
                              [productQtyKey(p.id)]: Math.max(1, Number(e.target.value) || 1),
                            }))
                          }
                        />
                        <button
                          className="btn-primary"
                          disabled={soldOut || busyId === `reserve:${p.id}`}
                          onClick={() => handleReserve(p)}
                        >
                          {busyId === `reserve:${p.id}` ? 'Reserving…' : soldOut ? 'Sold Out' : 'Reserve Item'}
                        </button>
                      </div>
                    </article>
                  );
                })}
              </div>
              {filteredProducts.length === 0 && !loadingCatalog && (
                <div className="empty-state">No products found for {selectedStore}.</div>
              )}
            </section>

            {/* Reservations / Cart Sidebar */}
            <aside className="cart-pane">
              <div className="panel">
                <h2>Reserved Cart ({reservations.length})</h2>
                <p className="muted">
                  Stock is atomically locked in PostgreSQL for you until the reservation TTL expires.
                </p>

                <div className="sim-control">
                  <label htmlFor="mock-pay">Payment Simulator Mode</label>
                  <select id="mock-pay" value={mockPayment} onChange={(e) => setMockPayment(e.target.value)}>
                    <option value="auto">Auto (default config)</option>
                    <option value="succeed">Force Succeed</option>
                    <option value="delay">Force Delayed (1.5s)</option>
                    <option value="fail">Force Fail (Saga Release)</option>
                  </select>
                </div>

                {reservations.length === 0 ? (
                  <div className="empty-mini">Reserve a flash-sale item to begin checkout.</div>
                ) : (
                  <div className="res-list">
                    {reservations.map((r) => (
                      <div key={r.reservation_id} className="res-card">
                        <div className="res-head">
                          <strong>{r.product_name}</strong>
                          <ReservationTimer expiresAt={r.expires_at} />
                        </div>
                        <div className="res-meta">
                          <span>{r.store_id} · Qty {r.qty}</span>
                          <span>{formatPrice((r.price_cents || 0) * r.qty)}</span>
                        </div>
                        <div className="idem-line">
                          Idempotency-Key: <code>{r.idempotency_key}</code>
                        </div>
                        <button
                          className="btn-checkout"
                          disabled={busyId === `checkout:${r.reservation_id}`}
                          onClick={() => handleCheckout(r)}
                        >
                          {busyId === `checkout:${r.reservation_id}` ? 'Processing Saga…' : 'Checkout & Pay'}
                        </button>
                      </div>
                    ))}
                  </div>
                )}
              </div>
            </aside>
          </div>
        )}

        {activeTab === 'orders' && (
          <section className="panel">
            <div className="toolbar">
              <h2>Order Tracking & Saga State</h2>
              <button className="btn-secondary" onClick={refreshUserData}>Refresh Orders</button>
            </div>
            {orders.length === 0 ? (
              <div className="empty-state">No orders placed in this session yet.</div>
            ) : (
              <div className="table-wrap">
                <table>
                  <thead>
                    <tr>
                      <th>Order ID</th>
                      <th>Store / SKU</th>
                      <th>Qty</th>
                      <th>Amount</th>
                      <th>Status</th>
                      <th>Failure Reason</th>
                      <th>Created</th>
                    </tr>
                  </thead>
                  <tbody>
                    {orders.map((o) => (
                      <tr key={o.id}>
                        <td><code>{o.id}</code></td>
                        <td>{o.store_id} / {o.product_id}</td>
                        <td>{o.qty}</td>
                        <td>{formatPrice(o.amount_cents, o.currency)}</td>
                        <td>
                          <span className={`status-pill status-${o.status.toLowerCase()}`}>
                            {o.status}
                          </span>
                        </td>
                        <td>{o.failure_reason || '—'}</td>
                        <td>{new Date(o.created_at).toLocaleTimeString()}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>
        )}

        {activeTab === 'notifications' && (
          <section className="panel">
            <h2>Order Notifications (Kafka Consumer)</h2>
            {notifications.length === 0 ? (
              <div className="empty-state">No notifications yet. Place an order to trigger Kafka events.</div>
            ) : (
              <div className="notif-list">
                {notifications.map((n) => (
                  <div key={n.event_id} className="notif-item">
                    <div className="notif-head">
                      <strong>{n.title}</strong>
                      <span className="muted">{new Date(n.created_at).toLocaleTimeString()}</span>
                    </div>
                    <p>{n.message}</p>
                    <small className="muted">Event: {n.event_type} · ID: {n.event_id}</small>
                  </div>
                ))}
              </div>
            )}
          </section>
        )}

        {activeTab === 'aiops' && (
          <section className="panel">
            <h2>AI Ops Assistant (Live Logs & Prometheus Metrics)</h2>
            <p className="muted">
              Queries real Prometheus RED metrics, structured JSONL service logs, transactional outbox status, and PostgreSQL zero-oversell audit.
            </p>
            <form onSubmit={handleAskAiOps} className="ai-form">
              <input
                type="text"
                value={aiQuestion}
                onChange={(e) => setAiQuestion(e.target.value)}
                placeholder="Ask e.g. Why did checkout errors spike at 20:03?"
              />
              <button className="btn-primary" type="submit" disabled={aiLoading}>
                {aiLoading ? 'Analyzing…' : 'Analyze Live Telemetry'}
              </button>
            </form>
            {aiAnswer && (
              <div className="ai-report">
                <pre className="ai-summary">{aiAnswer.answer}</pre>
                <details>
                  <summary>Inspect Raw Evidence JSON (Prometheus + Logs + DB Audit)</summary>
                  <pre className="ai-json">{JSON.stringify(aiAnswer.evidence, null, 2)}</pre>
                </details>
              </div>
            )}
          </section>
        )}
      </main>
    </div>
  );
}

function productQtyKey(id) {
  return id;
}

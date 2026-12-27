const { Pool } = require('pg');

const CITIES = ['Bengaluru', 'Mumbai', 'Delhi NCR', 'Hyderabad', 'Pune', 'Chennai', 'Kolkata', 'Ahmedabad'];
const ZONES = ['North', 'South', 'East', 'West', 'Central'];

const PRODUCTS = [
  { id: 'product_1', sku: 'BLK-FEST-001', name: 'Festive Dry Fruits Hamper (1kg)', category: 'Festive Specials', price_cents: 79900, desc: 'Almonds, cashews, pistachios & saffron raisins in a reusable gift tin.' },
  { id: 'product_2', sku: 'BLK-FEST-002', name: 'Sony WH-CH520 Wireless Headphones', category: 'Electronics', price_cents: 399900, desc: '50-hour battery life Bluetooth headphones — limited flash drop.' },
  { id: 'product_3', sku: 'BLK-FEST-003', name: 'Kaju Katli Royal Box (500g)', category: 'Sweets', price_cents: 44900, desc: 'Freshly prepared pure silver-leaf cashew fudge.' },
  { id: 'product_4', sku: 'BLK-FEST-004', name: 'Artisanal Brass Diya Set (12 pcs)', category: 'Home & Decor', price_cents: 59900, desc: 'Handcrafted temple-grade brass diyas for festival lighting.' },
  { id: 'product_5', sku: 'BLK-FEST-005', name: 'Anker 20000mAh Fast Powerbank', category: 'Electronics', price_cents: 229900, desc: 'USB-C PD 30W ultra-compact travel power bank.' },
  { id: 'product_6', sku: 'BLK-FEST-006', name: 'Cold-Pressed Kashmiri Saffron (2g)', category: 'Gourmet', price_cents: 69900, desc: 'Grade A1 Pampore Mongra kesar strands.' },
  { id: 'product_7', sku: 'BLK-FEST-007', name: 'Ferrero Rocher Celebration Pack (24 pcs)', category: 'Chocolates', price_cents: 84900, desc: 'Golden hazelnut milk chocolates festival edition.' },
  { id: 'product_8', sku: 'BLK-FEST-008', name: 'Smart LED Fairy Curtain Lights (300 LED)', category: 'Home & Decor', price_cents: 49900, desc: 'Warm white USB curtain lights with 8 lighting modes.' },
  { id: 'product_9', sku: 'BLK-FEST-009', name: 'Philips Air Fryer Essential 4.1L', category: 'Appliances', price_cents: 549900, desc: 'Rapid Air technology for festive snacks with 90% less oil.' },
  { id: 'product_10', sku: 'BLK-FEST-010', name: 'Belgian Dark Chocolate Truffle Box', category: 'Chocolates', price_cents: 54900, desc: '70% single-origin cocoa assorted festive truffles.' },
  { id: 'product_11', sku: 'BLK-FEST-011', name: 'Hand-Poured Sandalwood Candle Trio', category: 'Home & Decor', price_cents: 64900, desc: 'Soy wax scented candles with 40h burn time each.' },
  { id: 'product_12', sku: 'BLK-FEST-012', name: 'boAt Stone 352 Bluetooth Speaker', category: 'Electronics', price_cents: 139900, desc: 'IPX7 splash-resistant 10W RMS portable speaker.' },
  { id: 'product_13', sku: 'BLK-FEST-013', name: 'Organic Cold-Pressed Ghee (500ml)', category: 'Pantry', price_cents: 74900, desc: 'Traditional Bilona A2 cow ghee in glass jar.' },
  { id: 'product_14', sku: 'BLK-FEST-014', name: 'Designer Rangoli Stencil & Color Kit', category: 'Festive Specials', price_cents: 34900, desc: '10 reusable stencils with 12 vibrant herbal colors.' },
  { id: 'product_15', sku: 'BLK-FEST-015', name: 'Nespresso Assorted Discovery Pack (30 caps)', category: 'Beverages', price_cents: 169900, desc: 'Medium to dark roast espresso capsules for guests.' },
  { id: 'product_16', sku: 'BLK-FEST-016', name: 'Instant Film Camera Mini Bundle', category: 'Electronics', price_cents: 479900, desc: 'Includes 20 instant film sheets & festive carry pouch.' },
  { id: 'product_17', sku: 'BLK-FEST-017', name: 'Royal Masala Chai Gift Tin (250g)', category: 'Beverages', price_cents: 39900, desc: 'Whole-spice Assam tea blended with cardamom & clove.' },
  { id: 'product_18', sku: 'BLK-FEST-018', name: 'Copper Hammered Serving Carafe Set', category: 'Home & Decor', price_cents: 119900, desc: '1L carafe with 2 hammered tumblers.' },
  { id: 'product_19', sku: 'BLK-FEST-019', name: 'Silk Embroidered Festive Cushion Covers (4 pcs)', category: 'Home & Decor', price_cents: 89900, desc: '16x16 inch gold-zari decorative cushion covers.' },
  { id: 'product_20', sku: 'BLK-FEST-020', name: 'Luxury Perfume Discovery Coffret (5x10ml)', category: 'Personal Care', price_cents: 129900, desc: 'Unisex oud, amber, neroli, musk & vetiver miniatures.' },
];

async function seed() {
  const connectionString =
    process.env.DATABASE_URL || 'postgres://blinkut:blinkut_pass@localhost:5432/blinkut';
  const pool = new Pool({ connectionString });
  const storeCount = Number.parseInt(process.env.SEED_STORE_COUNT || '500', 10);
  const unitsPerStoreProduct = Number.parseInt(process.env.SEED_UNITS_PER_SKU || '5', 10); // 500 * 20 * 5 = 50,000 exact units!

  const client = await pool.connect();
  try {
    console.log(`[seed] seeding ${storeCount} dark stores, ${PRODUCTS.length} products (${storeCount * PRODUCTS.length * unitsPerStoreProduct} total units)...`);
    await client.query('BEGIN');

    // 1. Seed 500 dark stores using generate_series for speed
    const storeValues = [];
    for (let i = 1; i <= storeCount; i++) {
      const city = CITIES[(i - 1) % CITIES.length];
      const zone = ZONES[Math.floor((i - 1) / CITIES.length) % ZONES.length];
      storeValues.push([`store_${i}`, `Blinkut Dark Store #${i} (${city} ${zone})`, city, zone]);
    }
    const storeBatch = 100;
    for (let i = 0; i < storeValues.length; i += storeBatch) {
      const chunk = storeValues.slice(i, i + storeBatch);
      const placeholders = chunk
        .map((_, idx) => `($${idx * 4 + 1}, $${idx * 4 + 2}, $${idx * 4 + 3}, $${idx * 4 + 4})`)
        .join(', ');
      await client.query(
        `INSERT INTO catalog.stores (id, name, city, zone)
         VALUES ${placeholders}
         ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, city = EXCLUDED.city, zone = EXCLUDED.zone, updated_at = NOW()`,
        chunk.flat()
      );
    }

    // 2. Seed 20 flash-sale products
    const flashSaleAt = new Date().toISOString();
    for (const p of PRODUCTS) {
      await client.query(
        `INSERT INTO catalog.products (id, sku, name, description, category, price_cents, currency, image_url, is_flash_sale, flash_sale_at)
         VALUES ($1, $2, $3, $4, $5, $6, 'INR', $7, TRUE, $8)
         ON CONFLICT (id) DO UPDATE SET
           name = EXCLUDED.name,
           description = EXCLUDED.description,
           category = EXCLUDED.category,
           price_cents = EXCLUDED.price_cents,
           updated_at = NOW()`,
        [p.id, p.sku, p.name, p.desc, p.category, p.price_cents, `/images/${p.id}.svg`, flashSaleAt]
      );
    }

    // 3. Seed 500 x 20 = 10,000 inventory rows (5 units each = 50,000 units)
    await client.query(
      `INSERT INTO inventory.inventory_items (store_id, product_id, initial_stock, available_stock, reserved_stock, sold_stock, version)
       SELECT s.id, p.id, $1, $1, 0, 0, 1
       FROM catalog.stores s
       CROSS JOIN catalog.products p
       ON CONFLICT (store_id, product_id) DO NOTHING`,
      [unitsPerStoreProduct]
    );

    // 4. Populate CQRS read model initially from inventory_items
    await client.query(
      `INSERT INTO catalog.store_product_read_model (store_id, product_id, available_stock, reserved_stock, sold_stock, stock_version, stock_as_of)
       SELECT store_id, product_id, available_stock, reserved_stock, sold_stock, version, NOW()
       FROM inventory.inventory_items
       ON CONFLICT (store_id, product_id) DO UPDATE SET
         available_stock = EXCLUDED.available_stock,
         reserved_stock = EXCLUDED.reserved_stock,
         sold_stock = EXCLUDED.sold_stock,
         stock_version = EXCLUDED.stock_version,
         stock_as_of = NOW()`
    );

    const summary = await client.query(`
      SELECT COUNT(*)::int AS sku_rows, COALESCE(SUM(available_stock + reserved_stock + sold_stock), 0)::int AS total_units
      FROM inventory.inventory_items
    `);

    await client.query('COMMIT');
    console.log(
      `[seed] complete: ${storeCount} stores, ${PRODUCTS.length} products, ${summary.rows[0].sku_rows} store-product rows, ${summary.rows[0].total_units} total units`
    );
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
    await pool.end();
  }
}

if (require.main === module) {
  seed().catch((err) => {
    console.error('[seed] failed:', err);
    process.exit(1);
  });
}

module.exports = { seed, PRODUCTS };

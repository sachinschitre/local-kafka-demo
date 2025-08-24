import Database from 'better-sqlite3';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

let db;

export async function initDb(customDbPath = null) {
  const dbPath = customDbPath || join(__dirname, '../../data/orders.db');
  
  // Ensure data directory exists
  const dataDir = dirname(dbPath);
  try {
    const fs = await import('fs');
    if (!fs.existsSync(dataDir)) {
      fs.mkdirSync(dataDir, { recursive: true });
    }
  } catch (error) {
    console.warn('Could not create data directory:', error.message);
  }

  db = new Database(dbPath);
  
  // Create orders table if it doesn't exist
  db.exec(`
    CREATE TABLE IF NOT EXISTS orders (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      orderId TEXT UNIQUE NOT NULL,
      customerId TEXT NOT NULL,
      items TEXT NOT NULL,
      paymentMethod TEXT NOT NULL,
      total REAL NOT NULL,
      timestamp TEXT NOT NULL,
      status TEXT NOT NULL,
      processedAt TEXT NOT NULL,
      created_at DATETIME DEFAULT CURRENT_TIMESTAMP
    )
  `);

  // Create index for faster lookups
  db.exec(`
    CREATE INDEX IF NOT EXISTS idx_order_id ON orders(orderId);
    CREATE INDEX IF NOT EXISTS idx_customer_id ON orders(customerId);
    CREATE INDEX IF NOT EXISTS idx_status ON orders(status);
  `);

  console.log('✅ Database initialized successfully');
  return db;
}

export function insertOrder(orderData) {
  if (!db) {
    throw new Error('Database not initialized. Call initDb() first.');
  }

  const stmt = db.prepare(`
    INSERT INTO orders (
      orderId, customerId, items, paymentMethod, total, 
      timestamp, status, processedAt
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
  `);

  try {
    const result = stmt.run(
      orderData.orderId,
      orderData.customerId,
      JSON.stringify(orderData.items),
      orderData.paymentMethod,
      orderData.total,
      orderData.timestamp,
      orderData.status,
      new Date().toISOString()
    );

    return {
      success: true,
      id: result.lastInsertRowid,
      orderId: orderData.orderId
    };
  } catch (error) {
    if (error.code === 'SQLITE_CONSTRAINT_UNIQUE') {
      return {
        success: false,
        error: 'Order already exists',
        orderId: orderData.orderId
      };
    }
    
    return {
      success: false,
      error: error.message
    };
  }
}

export function getOrder(orderId) {
  if (!db) {
    throw new Error('Database not initialized. Call initDb() first.');
  }

  const stmt = db.prepare('SELECT * FROM orders WHERE orderId = ?');
  return stmt.get(orderId);
}

export function getAllOrders(limit = 100) {
  if (!db) {
    throw new Error('Database not initialized. Call initDb() first.');
  }

  const stmt = db.prepare('SELECT * FROM orders ORDER BY created_at DESC LIMIT ?');
  return stmt.all(limit);
}

export function getOrdersByCustomer(customerId, limit = 50) {
  if (!db) {
    throw new Error('Database not initialized. Call initDb() first.');
  }

  const stmt = db.prepare('SELECT * FROM orders WHERE customerId = ? ORDER BY created_at DESC LIMIT ?');
  return stmt.all(customerId, limit);
}

export function closeDb() {
  if (db) {
    db.close();
    console.log('✅ Database connection closed');
  }
}

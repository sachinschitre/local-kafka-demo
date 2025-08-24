import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { initDb, insertOrder, getOrder, getAllOrders, closeDb } from './db.js';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';
import fs from 'fs';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

describe('Database Functions', () => {
  let testDbPath;
  
  beforeEach(async () => {
    // Create a temporary test database with unique name
    const timestamp = Date.now();
    testDbPath = join(__dirname, `../../data/test-orders-${timestamp}.db`);
    
    // Clean up any existing test database
    if (fs.existsSync(testDbPath)) {
      fs.unlinkSync(testDbPath);
    }
    
    // Initialize test database with custom path
    await initDb(testDbPath);
  });
  
  afterEach(() => {
    // Clean up test database
    closeDb();
    
    if (fs.existsSync(testDbPath)) {
      fs.unlinkSync(testDbPath);
    }
  });
  
  describe('insertOrder', () => {
    it('should insert a valid order successfully', () => {
      const orderData = {
        orderId: 'test-order-001',
        customerId: 'customer-001',
        items: [
          { productId: 'coffee-001', name: 'Espresso', price: 2.50, quantity: 1 }
        ],
        paymentMethod: 'credit_card',
        total: 2.50,
        timestamp: '2025-08-23T10:00:00.000Z',
        status: 'pending'
      };
      
      const result = insertOrder(orderData);
      
      expect(result.success).toBe(true);
      expect(result.orderId).toBe('test-order-001');
      expect(result.id).toBeDefined();
      expect(typeof result.id).toBe('number');
    });
    
    it('should reject duplicate order IDs', () => {
      const orderData = {
        orderId: 'test-order-002',
        customerId: 'customer-001',
        items: [
          { productId: 'coffee-001', name: 'Espresso', price: 2.50, quantity: 1 }
        ],
        paymentMethod: 'credit_card',
        total: 2.50,
        timestamp: '2025-08-23T10:00:00.000Z',
        status: 'pending'
      };
      
      // Insert first order
      const firstResult = insertOrder(orderData);
      expect(firstResult.success).toBe(true);
      
      // Try to insert duplicate
      const duplicateResult = insertOrder(orderData);
      expect(duplicateResult.success).toBe(false);
      expect(duplicateResult.error).toBe('Order already exists');
      expect(duplicateResult.orderId).toBe('test-order-002');
    });
    
    it('should handle orders with multiple items', () => {
      const orderData = {
        orderId: 'test-order-003',
        customerId: 'customer-002',
        items: [
          { productId: 'coffee-001', name: 'Espresso', price: 2.50, quantity: 2 },
          { productId: 'pastry-001', name: 'Croissant', price: 3.25, quantity: 1 }
        ],
        paymentMethod: 'mobile_payment',
        total: 8.25,
        timestamp: '2025-08-23T10:00:00.000Z',
        status: 'pending'
      };
      
      const result = insertOrder(orderData);
      
      expect(result.success).toBe(true);
      expect(result.orderId).toBe('test-order-003');
    });
    
    it('should store items as JSON string', () => {
      const orderData = {
        orderId: 'test-order-004',
        customerId: 'customer-003',
        items: [
          { productId: 'coffee-001', name: 'Espresso', price: 2.50, quantity: 1 }
        ],
        paymentMethod: 'cash',
        total: 2.50,
        timestamp: '2025-08-23T10:00:00.000Z',
        status: 'pending'
      };
      
      const result = insertOrder(orderData);
      expect(result.success).toBe(true);
      
      // Retrieve the order and verify items are stored as JSON
      const retrievedOrder = getOrder('test-order-004');
      expect(retrievedOrder).toBeDefined();
      expect(retrievedOrder.items).toBe(JSON.stringify(orderData.items));
      
      // Parse items back to verify content
      const parsedItems = JSON.parse(retrievedOrder.items);
      expect(parsedItems).toEqual(orderData.items);
    });
    
    it('should add processedAt timestamp', () => {
      const orderData = {
        orderId: 'test-order-005',
        customerId: 'customer-004',
        items: [
          { productId: 'coffee-001', name: 'Espresso', price: 2.50, quantity: 1 }
        ],
        paymentMethod: 'debit_card',
        total: 2.50,
        timestamp: '2025-08-23T10:00:00.000Z',
        status: 'pending'
      };
      
      const beforeInsert = new Date();
      const result = insertOrder(orderData);
      const afterInsert = new Date();
      
      expect(result.success).toBe(true);
      
      const retrievedOrder = getOrder('test-order-005');
      expect(retrievedOrder.processedAt).toBeDefined();
      
      const processedAt = new Date(retrievedOrder.processedAt);
      expect(processedAt.getTime()).toBeGreaterThanOrEqual(beforeInsert.getTime());
      expect(processedAt.getTime()).toBeLessThanOrEqual(afterInsert.getTime());
    });
  });
  
  describe('getOrder', () => {
    it('should retrieve an existing order', () => {
      const orderData = {
        orderId: 'test-order-006',
        customerId: 'customer-005',
        items: [
          { productId: 'coffee-001', name: 'Espresso', price: 2.50, quantity: 1 }
        ],
        paymentMethod: 'credit_card',
        total: 2.50,
        timestamp: '2025-08-23T10:00:00.000Z',
        status: 'pending'
      };
      
      insertOrder(orderData);
      const retrievedOrder = getOrder('test-order-006');
      
      expect(retrievedOrder).toBeDefined();
      expect(retrievedOrder.orderId).toBe('test-order-006');
      expect(retrievedOrder.customerId).toBe('customer-005');
      expect(retrievedOrder.total).toBe(2.50);
      expect(retrievedOrder.paymentMethod).toBe('credit_card');
    });
    
    it('should return undefined for non-existent order', () => {
      const retrievedOrder = getOrder('non-existent-order');
      expect(retrievedOrder).toBeUndefined();
    });
  });
  
  describe('getAllOrders', () => {
    it('should retrieve all orders with limit', () => {
      // Insert multiple orders
      const orders = [
        {
          orderId: 'test-order-007',
          customerId: 'customer-006',
          items: [{ productId: 'coffee-001', name: 'Espresso', price: 2.50, quantity: 1 }],
          paymentMethod: 'credit_card',
          total: 2.50,
          timestamp: '2025-08-23T10:00:00.000Z',
          status: 'pending'
        },
        {
          orderId: 'test-order-008',
          customerId: 'customer-007',
          items: [{ productId: 'pastry-001', name: 'Croissant', price: 3.25, quantity: 1 }],
          paymentMethod: 'cash',
          total: 3.25,
          timestamp: '2025-08-23T10:00:00.000Z',
          status: 'pending'
        }
      ];
      
      orders.forEach(order => insertOrder(order));
      
      const allOrders = getAllOrders(10);
      expect(allOrders).toHaveLength(2);
      // Orders are returned in insertion order, so first inserted comes first
      expect(allOrders[0].orderId).toBe('test-order-007');
      expect(allOrders[1].orderId).toBe('test-order-008');
    });
  });
});

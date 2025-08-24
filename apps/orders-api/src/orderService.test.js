import { describe, it, expect } from 'vitest';
import { calculateTotal, validateOrder, orderSchema } from './orderService.js';

describe('Order Service', () => {
  describe('calculateTotal', () => {
    it('should calculate total correctly for single item', () => {
      const items = [
        { productId: '1', name: 'Coffee', price: 3.50, quantity: 1 }
      ];
      expect(calculateTotal(items)).toBe(3.50);
    });

    it('should calculate total correctly for multiple items', () => {
      const items = [
        { productId: '1', name: 'Coffee', price: 3.50, quantity: 2 },
        { productId: '2', name: 'Croissant', price: 2.75, quantity: 1 }
      ];
      expect(calculateTotal(items)).toBe(9.75); // (3.50 * 2) + (2.75 * 1)
    });

    it('should handle zero quantity', () => {
      const items = [
        { productId: '1', name: 'Coffee', price: 3.50, quantity: 0 }
      ];
      expect(calculateTotal(items)).toBe(0);
    });

    it('should handle empty items array', () => {
      expect(calculateTotal([])).toBe(0);
    });

    it('should handle decimal prices and quantities', () => {
      const items = [
        { productId: '1', name: 'Coffee', price: 3.99, quantity: 2.5 }
      ];
      expect(calculateTotal(items)).toBeCloseTo(9.975, 3); // 3.99 * 2.5
    });
  });

  describe('validateOrder', () => {
    it('should validate a valid order', () => {
      const validOrder = {
        customerId: 'customer123',
        items: [
          { productId: '1', name: 'Coffee', price: 3.50, quantity: 1 }
        ],
        paymentMethod: 'credit_card'
      };

      const result = validateOrder(validOrder);
      expect(result.success).toBe(true);
      expect(result.data).toEqual(validOrder);
    });

    it('should reject order with missing customerId', () => {
      const invalidOrder = {
        items: [
          { productId: '1', name: 'Coffee', price: 3.50, quantity: 1 }
        ],
        paymentMethod: 'credit_card'
      };

      const result = validateOrder(invalidOrder);
      expect(result.success).toBe(false);
      expect(result.error).toBeDefined();
    });

    it('should reject order with empty items array', () => {
      const invalidOrder = {
        customerId: 'customer123',
        items: [],
        paymentMethod: 'credit_card'
      };

      const result = validateOrder(invalidOrder);
      expect(result.success).toBe(false);
      expect(result.error).toBeDefined();
    });

    it('should reject order with invalid payment method', () => {
      const invalidOrder = {
        customerId: 'customer123',
        items: [
          { productId: '1', name: 'Coffee', price: 3.50, quantity: 1 }
        ],
        paymentMethod: 'invalid_method'
      };

      const result = validateOrder(invalidOrder);
      expect(result.success).toBe(false);
      expect(result.error).toBeDefined();
    });

    it('should reject order with invalid item data', () => {
      const invalidOrder = {
        customerId: 'customer123',
        items: [
          { productId: '1', name: 'Coffee', price: -3.50, quantity: 1 } // Negative price
        ],
        paymentMethod: 'credit_card'
      };

      const result = validateOrder(invalidOrder);
      expect(result.success).toBe(false);
      expect(result.error).toBeDefined();
    });
  });

  describe('orderSchema', () => {
    it('should accept valid order data', () => {
      const validOrder = {
        customerId: 'customer123',
        items: [
          { productId: '1', name: 'Coffee', price: 3.50, quantity: 1 }
        ],
        paymentMethod: 'credit_card'
      };

      expect(() => orderSchema.parse(validOrder)).not.toThrow();
    });

    it('should reject invalid payment methods', () => {
      const invalidOrder = {
        customerId: 'customer123',
        items: [
          { productId: '1', name: 'Coffee', price: 3.50, quantity: 1 }
        ],
        paymentMethod: 'invalid_method'
      };

      expect(() => orderSchema.parse(invalidOrder)).toThrow();
    });
  });
});

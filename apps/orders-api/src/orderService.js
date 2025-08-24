import { z } from 'zod';

// Validation schemas
export const itemSchema = z.object({
  productId: z.string().min(1, 'Product ID is required'),
  name: z.string().min(1, 'Product name is required'),
  price: z.number().positive('Price must be positive'),
  quantity: z.number().int().positive('Quantity must be a positive integer')
});

export const orderSchema = z.object({
  customerId: z.string().min(1, 'Customer ID is required'),
  items: z.array(itemSchema).min(1, 'At least one item is required'),
  paymentMethod: z.enum(['credit_card', 'debit_card', 'cash', 'mobile_payment'], {
    errorMap: () => ({ message: 'Payment method must be one of: credit_card, debit_card, cash, mobile_payment' })
  })
});

// Business logic
export function calculateTotal(items) {
  return items.reduce((total, item) => {
    return total + (item.price * item.quantity);
  }, 0);
}

// Validate order data
export function validateOrder(orderData) {
  try {
    return { success: true, data: orderSchema.parse(orderData) };
  } catch (error) {
    return { success: false, error };
  }
}

// Format order for Kafka
export function formatOrderForKafka(orderData, orderId) {
  return {
    orderId,
    customerId: orderData.customerId,
    items: orderData.items,
    paymentMethod: orderData.paymentMethod,
    total: calculateTotal(orderData.items),
    timestamp: new Date().toISOString(),
    status: 'pending'
  };
}


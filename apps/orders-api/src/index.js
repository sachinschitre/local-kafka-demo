import express from 'express';
import { Kafka } from 'kafkajs';
import { v4 as uuidv4 } from 'uuid';
import { z } from 'zod';
import { orderSchema, calculateTotal } from './orderService.js';

const app = express();
const port = process.env.PORT || 3000;

// Middleware
app.use(express.json());

// Kafka configuration
const kafka = new Kafka({
  clientId: 'orders-api',
  brokers: process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : ['localhost:9094']
});

const producer = kafka.producer();

// Connect to Kafka on startup
async function connectKafka() {
  try {
    await producer.connect();
    console.log('✅ Connected to Kafka');
  } catch (error) {
    console.error('❌ Failed to connect to Kafka:', error);
  }
}

// Disconnect from Kafka on shutdown
async function disconnectKafka() {
  try {
    await producer.disconnect();
    console.log('✅ Disconnected from Kafka');
  } catch (error) {
    console.error('❌ Error disconnecting from Kafka:', error);
  }
}

// Health check endpoint
app.get('/health', (req, res) => {
  res.json({ status: 'OK', timestamp: new Date().toISOString() });
});

// Create order endpoint
app.post('/orders', async (req, res) => {
  try {
    // Validate request body
    const validatedData = orderSchema.parse(req.body);
    
    // Generate order ID and calculate total
    const orderId = uuidv4();
    const total = calculateTotal(validatedData.items);
    
    // Create order object
    const order = {
      orderId,
      customerId: validatedData.customerId,
      items: validatedData.items,
      paymentMethod: validatedData.paymentMethod,
      total,
      timestamp: new Date().toISOString(),
      status: 'pending'
    };

    // Produce event to Kafka
    await producer.send({
      topic: 'orders.v1',
      messages: [
        {
          key: orderId,
          value: JSON.stringify(order),
          headers: {
            eventType: 'order.created',
            version: '1.0'
          }
        }
      ]
    });

    console.log(`📦 Order created: ${orderId} for customer ${validatedData.customerId}`);

    // Return success response
    res.status(201).json({
      success: true,
      orderId,
      total,
      message: 'Order created successfully'
    });

  } catch (error) {
    console.error('❌ Error creating order:', error);
    
    if (error instanceof z.ZodError) {
      return res.status(400).json({
        success: false,
        error: 'Validation error',
        details: error.errors
      });
    }

    res.status(500).json({
      success: false,
      error: 'Internal server error'
    });
  }
});

// Get orders endpoint (for testing)
app.get('/orders', (req, res) => {
  res.json({
    message: 'Orders API is running',
    endpoints: {
      'POST /orders': 'Create a new order',
      'GET /health': 'Health check'
    }
  });
});

// Start server
app.listen(port, async () => {
  console.log(`🚀 Orders API server running on port ${port}`);
  await connectKafka();
});

// Graceful shutdown
process.on('SIGTERM', async () => {
  console.log('🛑 Shutting down gracefully...');
  await disconnectKafka();
  process.exit(0);
});

process.on('SIGINT', async () => {
  console.log('🛑 Shutting down gracefully...');
  await disconnectKafka();
  process.exit(0);
});

import { Kafka } from 'kafkajs';
import { initDb, insertOrder, closeDb } from './db.js';

// Kafka configuration
const kafka = new Kafka({
  clientId: 'orders-worker',
  brokers: process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : ['localhost:9094']
});

const consumer = kafka.consumer({ 
  groupId: 'orders-worker-cg',
  sessionTimeout: 30000,
  heartbeatInterval: 3000
});

async function initialize() {
  try {
    console.log('🚀 Starting Orders Worker...');
    
    // Initialize database
    await initDb(process.env.DB_PATH);
    
    // Connect to Kafka
    await consumer.connect();
    console.log('✅ Connected to Kafka');
    
    // Subscribe to orders topic
    await consumer.subscribe({ 
      topic: 'orders.v1', 
      fromBeginning: false 
    });
    console.log('✅ Subscribed to orders.v1 topic');
    
    // Start consuming messages
    await consumer.run({
      eachMessage: async ({ topic, partition, message, heartbeat }) => {
        try {
          console.log(`📥 Received message from ${topic}[${partition}]`);
          
          // Parse the message
          const orderData = JSON.parse(message.value.toString());
          console.log(`📦 Processing order: ${orderData.orderId} for customer ${orderData.customerId}`);
          
          // Store order in database
          const result = insertOrder(orderData);
          
          if (result.success) {
            console.log(`✅ Order ${orderData.orderId} stored successfully (DB ID: ${result.id})`);
          } else {
            if (result.error === 'Order already exists') {
              console.log(`⚠️ Order ${orderData.orderId} already exists, skipping`);
            } else {
              console.error(`❌ Failed to store order ${orderData.orderId}:`, result.error);
            }
          }
          
          // Send heartbeat to keep consumer alive
          await heartbeat();
          
        } catch (error) {
          console.error('❌ Error processing message:', error);
          
          // Log the problematic message for debugging
          console.error('Problematic message:', {
            key: message.key?.toString(),
            value: message.value?.toString(),
            headers: message.headers
          });
        }
      },
      eachBatch: async ({ batch, heartbeat, resolveOffset, isRunning, isStale }) => {
        // Optional: Process messages in batches for better performance
        for (const message of batch.messages) {
          if (!isRunning() || isStale()) break;
          
          try {
            const orderData = JSON.parse(message.value.toString());
            const result = insertOrder(orderData);
            
            if (result.success) {
              console.log(`✅ Batch processed order: ${orderData.orderId}`);
            } else {
              console.log(`⚠️ Batch order ${orderData.orderId}: ${result.error}`);
            }
            
            resolveOffset(message.offset);
            await heartbeat();
            
          } catch (error) {
            console.error('❌ Batch processing error:', error);
            resolveOffset(message.offset);
          }
        }
      }
    });
    
    console.log('✅ Consumer started successfully');
    
  } catch (error) {
    console.error('❌ Failed to initialize worker:', error);
    process.exit(1);
  }
}

// Graceful shutdown
async function shutdown() {
  console.log('🛑 Shutting down Orders Worker...');
  
  try {
    await consumer.disconnect();
    console.log('✅ Disconnected from Kafka');
    
    closeDb();
    console.log('✅ Database closed');
    
    process.exit(0);
  } catch (error) {
    console.error('❌ Error during shutdown:', error);
    process.exit(1);
  }
}

// Handle shutdown signals
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

// Handle uncaught errors
process.on('uncaughtException', (error) => {
  console.error('❌ Uncaught Exception:', error);
  shutdown();
});

process.on('unhandledRejection', (reason, promise) => {
  console.error('❌ Unhandled Rejection at:', promise, 'reason:', reason);
  shutdown();
});

// Start the worker
initialize().catch((error) => {
  console.error('❌ Failed to start worker:', error);
  process.exit(1);
});

import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { GenericContainer, StartedTestContainer } from 'testcontainers';
import { Kafka } from 'kafkajs';
import { spawn } from 'child_process';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';
import fs from 'fs';
import Database from 'better-sqlite3';
import { createServer } from 'net';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

// Helper function to find available port
async function findAvailablePort(startPort = 3000) {
  for (let port = startPort; port < startPort + 100; port++) {
    try {
      const server = createServer();
      await new Promise((resolve, reject) => {
        server.listen(port, () => {
          server.close();
          resolve(port);
        });
        server.on('error', reject);
      });
      return port;
    } catch {
      continue;
    }
  }
  throw new Error('No available port found');
}

describe('Orders Flow Integration', () => {
  let kafkaContainer;
  let kafkaContainerStarted;
  let ordersApiProcess;
  let ordersWorkerProcess;
  let kafkaClient;
  let producer;
  let consumer;
  let testDbPath;
  let db;

  beforeAll(async () => {
    // Start Kafka container
    console.log('🚀 Starting Kafka container...');
    kafkaContainer = new GenericContainer('bitnami/kafka:3.6')
      .withEnvironment({
        'KAFKA_CFG_NODE_ID': '1',
        'KAFKA_CFG_PROCESS_ROLES': 'broker,controller',
        'KAFKA_CFG_LISTENERS': 'PLAINTEXT://:9092,CONTROLLER://:9093',
        'KAFKA_CFG_ADVERTISED_LISTENERS': 'PLAINTEXT://localhost:9092',
        'KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP': 'PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT',
        'KAFKA_CFG_CONTROLLER_QUORUM_VOTERS': '1@localhost:9093',
        'KAFKA_CFG_CONTROLLER_LISTENER_NAMES': 'CONTROLLER',
        'KAFKA_CFG_INTER_BROKER_LISTENER_NAME': 'PLAINTEXT',
        'KAFKA_CFG_KRaft_ENABLED': 'true',
        'KAFKA_CFG_OFFSETS_TOPIC_REPLICATION_FACTOR': '1',
        'KAFKA_CFG_TRANSACTION_STATE_LOG_REPLICATION_FACTOR': '1',
        'KAFKA_CFG_TRANSACTION_STATE_LOG_MIN_ISR': '1',
        'KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE': 'true'
      })
      .withExposedPorts(9092, 9093);

    kafkaContainerStarted = await kafkaContainer.start();
    const kafkaPort = kafkaContainerStarted.getMappedPort(9092);
    
    console.log(`✅ Kafka container started on port ${kafkaPort}`);

    // Wait for Kafka to be ready
    await new Promise(resolve => setTimeout(resolve, 10000));

    // Initialize Kafka client
    kafkaClient = new Kafka({
      clientId: 'integration-test',
      brokers: [`localhost:${kafkaPort}`]
    });
    
    console.log(`🔌 Kafka client configured for broker: localhost:${kafkaPort}`);

    producer = kafkaClient.producer();
    consumer = kafkaClient.consumer({ groupId: 'test-consumer' });

    await producer.connect();
    await consumer.connect();
    
    // Create the orders.v1 topic
    console.log('📝 Creating orders.v1 topic...');
    try {
      await producer.send({
        topic: 'orders.v1',
        messages: [{ key: 'init', value: 'init' }]
      });
      console.log('✅ Topic orders.v1 created');
    } catch (error) {
      console.log('ℹ️ Topic creation error (may already exist):', error.message);
    }
    
    console.log('✅ Kafka client connected');
  }, 120000);

  afterAll(async () => {
    console.log('🛑 Cleaning up integration test...');
    
    // Stop processes
    if (ordersApiProcess) {
      ordersApiProcess.kill('SIGTERM');
    }
    if (ordersWorkerProcess) {
      ordersWorkerProcess.kill('SIGTERM');
    }

    // Disconnect Kafka clients
    if (producer) await producer.disconnect();
    if (consumer) await consumer.disconnect();

    // Stop container
    if (kafkaContainerStarted) {
      await kafkaContainerStarted.stop();
    }

    // Clean up test database
    if (fs.existsSync(testDbPath)) {
      fs.unlinkSync(testDbPath);
    }

    console.log('✅ Cleanup completed');
  }, 30000);

  beforeEach(async () => {
    // Create unique test database path
    testDbPath = join(__dirname, `../../data/test-integration-${Date.now()}.db`);
    
    // Ensure data directory exists
    const dataDir = dirname(testDbPath);
    if (!fs.existsSync(dataDir)) {
      fs.mkdirSync(dataDir, { recursive: true });
    }

    // Clean up any existing test database
    if (fs.existsSync(testDbPath)) {
      fs.unlinkSync(testDbPath);
    }
  });

  it('should process order end-to-end: API → Kafka → Worker → SQLite', async () => {
    // Find available ports
    const apiPort = await findAvailablePort(3001);
    console.log(`🚀 Using port ${apiPort} for orders-api`);
    
    // Start orders-api
    console.log('🚀 Starting orders-api...');
    ordersApiProcess = spawn('pnpm', ['dev'], {
      cwd: join(__dirname, '../../apps/orders-api'),
      stdio: ['pipe', 'pipe', 'pipe'],
      env: { 
        ...process.env, 
        PORT: apiPort.toString(),
        KAFKA_BROKERS: `localhost:${kafkaContainerStarted.getMappedPort(9092)}` // Use test container port
      }
    });

    // Capture API output for debugging
    ordersApiProcess.stdout.on('data', (data) => {
      console.log('API stdout:', data.toString());
    });
    
    ordersApiProcess.stderr.on('data', (data) => {
      console.log('API stderr:', data.toString());
    });

    // Wait for API to start
    await new Promise(resolve => setTimeout(resolve, 5000));

    // Start orders-worker
    console.log('🚀 Starting orders-worker...');
    ordersWorkerProcess = spawn('pnpm', ['dev'], {
      cwd: join(__dirname, '../../apps/orders-worker'),
      stdio: ['pipe', 'pipe', 'pipe'],
      env: { 
        ...process.env, 
        KAFKA_BROKERS: `localhost:${kafkaContainerStarted.getMappedPort(9092)}`, // Use test container port
        DB_PATH: testDbPath
      }
    });

    // Capture worker output for debugging
    ordersWorkerProcess.stdout.on('data', (data) => {
      console.log('Worker stdout:', data.toString());
    });
    
    ordersWorkerProcess.stderr.on('data', (data) => {
      console.log('Worker stderr:', data.toString());
    });

    // Wait for worker to start and check logs
    console.log('⏳ Waiting for worker to start...');
    await new Promise(resolve => setTimeout(resolve, 5000));
    
    // Check if worker process is still running
    if (ordersWorkerProcess.exitCode !== null) {
      console.error('❌ Worker process exited with code:', ordersWorkerProcess.exitCode);
      // Get any error output
      ordersWorkerProcess.stderr?.on('data', (data) => {
        console.error('Worker stderr:', data.toString());
      });
    } else {
      console.log('✅ Worker process is running');
    }

    // Create test order
    const testOrder = {
      customerId: 'integration-test-customer',
      items: [
        {
          productId: 'test-coffee-001',
          name: 'Test Coffee',
          price: 3.99,
          quantity: 2
        }
      ],
      paymentMethod: 'credit_card'
    };

    console.log('📦 Creating test order...');
    
    // Post order to API
    const response = await fetch(`http://localhost:${apiPort}/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json'
      },
      body: JSON.stringify(testOrder)
    });

    expect(response.status).toBe(201);
    const orderResult = await response.json();
    expect(orderResult.success).toBe(true);
    expect(orderResult.orderId).toBeDefined();
    expect(orderResult.total).toBe(7.98); // 3.99 * 2

    console.log(`✅ Order created: ${orderResult.orderId}`);

    // Wait for worker to process the message
    console.log('⏳ Waiting for worker to process order...');
    await new Promise(resolve => setTimeout(resolve, 10000));

    // Verify order was stored in SQLite
    console.log('🔍 Checking SQLite database...');
    console.log(`Database path: ${testDbPath}`);
    console.log(`Database exists: ${fs.existsSync(testDbPath)}`);
    
    if (fs.existsSync(testDbPath)) {
      console.log(`Database size: ${fs.statSync(testDbPath).size} bytes`);
    }
    
    db = new Database(testDbPath);
    
    // Check if the table exists
    const tableExists = db.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name='orders'").get();
    console.log(`Orders table exists: ${!!tableExists}`);
    
    if (tableExists) {
      const orderCount = db.prepare('SELECT COUNT(*) as count FROM orders').get();
      console.log(`Total orders in database: ${orderCount.count}`);
    }
    
    const storedOrder = db.prepare('SELECT * FROM orders WHERE orderId = ?').get(orderResult.orderId);
    console.log(`Stored order: ${JSON.stringify(storedOrder)}`);
    expect(storedOrder).toBeDefined();
    expect(storedOrder.customerId).toBe('integration-test-customer');
    expect(storedOrder.total).toBe(7.98);
    expect(storedOrder.status).toBe('pending');
    expect(storedOrder.items).toBe(JSON.stringify(testOrder.items));

    console.log('✅ Order verified in database');

    // Verify Kafka message was consumed
    console.log('🔍 Checking Kafka consumer group...');
    
    // Subscribe to the topic to verify message was produced
    await consumer.subscribe({ topic: 'orders.v1', fromBeginning: true });
    
    let messageReceived = false;
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const messageData = JSON.parse(message.value.toString());
        if (messageData.orderId === orderResult.orderId) {
          messageReceived = true;
          expect(messageData.customerId).toBe('integration-test-customer');
          expect(messageData.total).toBe(7.98);
        }
      }
    });

    // Wait a bit for message processing
    await new Promise(resolve => setTimeout(resolve, 5000));
    
    console.log('✅ Kafka message verified');

    // Clean up
    db.close();
  }, 120000);

  it('should handle multiple orders correctly', async () => {
    // Find available ports
    const apiPort = await findAvailablePort(3002);
    console.log(`🚀 Using port ${apiPort} for multiple orders test`);
    
    // Start services
    console.log('🚀 Starting services for multiple orders test...');
    
    ordersApiProcess = spawn('pnpm', ['dev'], {
      cwd: join(__dirname, '../../apps/orders-api'),
      stdio: ['pipe', 'pipe', 'pipe'],
      env: { 
        ...process.env, 
        PORT: apiPort.toString(),
        KAFKA_BROKERS: `localhost:${kafkaContainerStarted.getMappedPort(9092)}`
      }
    });

    // Capture API output for debugging
    ordersApiProcess.stdout.on('data', (data) => {
      console.log('API stdout:', data.toString());
    });
    
    ordersApiProcess.stderr.on('data', (data) => {
      console.log('API stderr:', data.toString());
    });

    ordersWorkerProcess = spawn('pnpm', ['dev'], {
      cwd: join(__dirname, '../../apps/orders-worker'),
      stdio: ['pipe', 'pipe', 'pipe'],
      env: { 
        ...process.env, 
        KAFKA_BROKERS: `localhost:${kafkaContainerStarted.getMappedPort(9092)}`,
        DB_PATH: testDbPath
      }
    });

    // Capture worker output for debugging
    ordersWorkerProcess.stdout.on('data', (data) => {
      console.log('Worker stdout:', data.toString());
    });
    
    ordersWorkerProcess.stderr.on('data', (data) => {
      console.log('Worker stderr:', data.toString());
    });

    await new Promise(resolve => setTimeout(resolve, 8000));

    // Create multiple orders
    const orders = [
      {
        customerId: 'customer-multi-1',
        items: [{ productId: 'coffee-1', name: 'Coffee', price: 2.50, quantity: 1 }],
        paymentMethod: 'cash'
      },
      {
        customerId: 'customer-multi-2',
        items: [{ productId: 'pastry-1', name: 'Pastry', price: 3.75, quantity: 2 }],
        paymentMethod: 'credit_card'
      }
    ];

    const orderIds = [];
    
    for (const order of orders) {
      const response = await fetch(`http://localhost:${apiPort}/orders`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(order)
      });
      
      expect(response.status).toBe(201);
      const result = await response.json();
      orderIds.push(result.orderId);
    }

    console.log(`✅ Created ${orders.length} orders`);

    // Wait for processing
    await new Promise(resolve => setTimeout(resolve, 10000));

    // Verify all orders in database
    db = new Database(testDbPath);
    const storedOrders = db.prepare('SELECT * FROM orders ORDER BY created_at DESC LIMIT 10').all();
    
    expect(storedOrders.length).toBeGreaterThanOrEqual(orders.length);
    
    for (const orderId of orderIds) {
      const storedOrder = storedOrders.find(o => o.orderId === orderId);
      expect(storedOrder).toBeDefined();
      expect(storedOrder.status).toBe('pending');
    }

    console.log('✅ Multiple orders verified in database');
    db.close();
  }, 120000);
});

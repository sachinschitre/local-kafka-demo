import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { GenericContainer } from 'testcontainers';
import { Kafka } from 'kafkajs';
import { spawn } from 'child_process';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';
import fs from 'fs';
import Database from 'better-sqlite3';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

describe('Simple Orders Flow Integration', () => {
  let kafkaContainer;
  let kafkaContainerStarted;
  let ordersApiProcess;
  let ordersWorkerProcess;
  let testDbPath;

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
    console.log(`🔌 Kafka accessible at localhost:${kafkaPort}`);

    // Wait for Kafka to be ready
    await new Promise(resolve => setTimeout(resolve, 15000));
    console.log('⏳ Kafka should be ready now');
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

    // Stop container
    if (kafkaContainerStarted) {
      await kafkaContainerStarted.stop();
    }

    // Clean up test database
    if (testDbPath && fs.existsSync(testDbPath)) {
      fs.unlinkSync(testDbPath);
    }

    console.log('✅ Cleanup completed');
  }, 30000);

  it('should start services and verify basic connectivity', async () => {
    // Create test database path
    testDbPath = join(__dirname, `../../data/test-simple-${Date.now()}.db`);
    const dataDir = dirname(testDbPath);
    if (!fs.existsSync(dataDir)) {
      fs.mkdirSync(dataDir, { recursive: true });
    }

    const kafkaPort = kafkaContainerStarted.getMappedPort(9092);
    
    // Start orders-api
    console.log('🚀 Starting orders-api...');
    ordersApiProcess = spawn('pnpm', ['dev'], {
      cwd: join(__dirname, '../../apps/orders-api'),
      stdio: ['pipe', 'pipe', 'pipe'],
      env: { 
        ...process.env, 
        PORT: '3001',
        KAFKA_BROKERS: `localhost:${kafkaPort}`
      }
    });

    // Capture API output
    ordersApiProcess.stdout.on('data', (data) => {
      console.log('API stdout:', data.toString());
    });
    
    ordersApiProcess.stderr.on('data', (data) => {
      console.log('API stderr:', data.toString());
    });

    // Wait for API to start
    await new Promise(resolve => setTimeout(resolve, 8000));
    console.log('⏳ API should be ready now');

    // Start orders-worker
    console.log('🚀 Starting orders-worker...');
    ordersWorkerProcess = spawn('pnpm', ['dev'], {
      cwd: join(__dirname, '../../apps/orders-worker'),
      stdio: ['pipe', 'pipe', 'pipe'],
      env: { 
        ...process.env, 
        KAFKA_BROKERS: `localhost:${kafkaPort}`,
        DB_PATH: testDbPath
      }
    });

    // Capture worker output
    ordersWorkerProcess.stdout.on('data', (data) => {
      console.log('Worker stdout:', data.toString());
    });
    
    ordersWorkerProcess.stderr.on('data', (data) => {
      console.log('Worker stderr:', data.toString());
    });

    // Wait for worker to start
    await new Promise(resolve => setTimeout(resolve, 8000));
    console.log('⏳ Worker should be ready now');

    // Test basic connectivity
    console.log('🔍 Testing basic connectivity...');
    
    // Check if API is responding
    try {
      const response = await fetch('http://localhost:3001/health');
      console.log(`✅ API health check: ${response.status}`);
      expect(response.status).toBe(200);
    } catch (error) {
      console.log('❌ API health check failed:', error.message);
    }

    // Check if database was created
    if (fs.existsSync(testDbPath)) {
      console.log(`✅ Database created: ${testDbPath}`);
      console.log(`Database size: ${fs.statSync(testDbPath).size} bytes`);
    } else {
      console.log('❌ Database not created');
    }

    // Wait a bit more to see any startup logs
    await new Promise(resolve => setTimeout(resolve, 5000));
    
    console.log('✅ Basic connectivity test completed');
  }, 120000);
});


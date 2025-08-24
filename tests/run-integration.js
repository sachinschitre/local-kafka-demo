#!/usr/bin/env node

import { execSync } from 'child_process';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

console.log('🚀 Running Integration Tests...');
console.log('This will:');
console.log('1. Start a test Kafka container');
console.log('2. Start orders-api and orders-worker');
console.log('3. Run end-to-end tests');
console.log('4. Clean up all resources');
console.log('');

try {
  // Run the integration tests
  execSync('npx vitest tests/integration/ --run', {
    cwd: join(__dirname, '..'),
    stdio: 'inherit'
  });
  
  console.log('✅ Integration tests completed successfully!');
} catch (error) {
  console.error('❌ Integration tests failed:', error.message);
  process.exit(1);
}


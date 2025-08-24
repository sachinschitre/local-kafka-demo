// Global test setup
import { beforeAll, afterAll } from 'vitest';

// Set longer timeouts for integration tests
beforeAll(() => {
  // Increase timeout for integration tests
  process.env.NODE_ENV = 'test';
});

afterAll(() => {
  // Cleanup after all tests
  process.env.NODE_ENV = 'development';
});

